use super::{runtime::Runtime,worker::Config};
use super::actor::{Actor,Message};
use super::reader::{self,Reader};
use super::{remote_links::RemoteLinks,remote_startup::{RemoteStartup,RemoteStartupOptions}};
use crate::Error;
use ox_host_wire::{JsonlDecoder,host::{Request,Command}};
use serde_json::json;
use std::{collections::{BTreeMap,VecDeque},fs,io::{Read,Write},path::PathBuf,sync::atomic::{AtomicBool,Ordering},time::{Duration,Instant}};
use ox_native::{AsRawFd,MetadataExt,UnixListener,UnixStream};

const OUT:usize=2*ox_host_wire::DEFAULT_MAX_FRAME_BYTES;
const RESIDENT:usize=64;
const HEADROOM:usize=16;
const CLIENTS:usize=2*RESIDENT+HEADROOM;
const ACCEPTS:usize=256;
static STOP:AtomicBool=AtomicBool::new(false);
#[cfg(unix)]
extern "C" fn stop_signal(_:libc::c_int) {STOP.store(true,Ordering::Relaxed);}

#[cfg(windows)]
fn raise_open_files() {}

#[cfg(unix)]
fn raise_open_files() {
    let mut limit:libc::rlimit=unsafe {std::mem::zeroed()};
    if unsafe {libc::getrlimit(libc::RLIMIT_NOFILE,&mut limit)}!=0 {return;}
    #[cfg(target_os="macos")]
    let ceiling={
        let mut value:libc::c_int=0;let mut size=std::mem::size_of::<libc::c_int>();
        if unsafe {libc::sysctlbyname(c"kern.maxfilesperproc".as_ptr(),(&mut value as *mut libc::c_int).cast(),&mut size,std::ptr::null_mut(),0)}==0
            {value as libc::rlim_t} else {limit.rlim_cur}
    };
    #[cfg(not(target_os="macos"))]
    let ceiling=limit.rlim_max;
    let wanted=ceiling.min(limit.rlim_max);
    if wanted>limit.rlim_cur {limit.rlim_cur=wanted;unsafe {libc::setrlimit(libc::RLIMIT_NOFILE,&limit);}}
}

fn peer_process(stream:&UnixStream)->Option<(u32,String)> {
    #[cfg(target_os="macos")]
    let pid={let mut pid:libc::pid_t=0;let mut len=std::mem::size_of_val(&pid) as libc::socklen_t;
        if unsafe{libc::getsockopt(stream.as_raw_fd(),0,2,(&mut pid as *mut libc::pid_t).cast(),&mut len)}!=0 {return None;} pid};
    #[cfg(target_os="linux")]
    let pid={let mut cred:libc::ucred=unsafe{std::mem::zeroed()};let mut len=std::mem::size_of_val(&cred) as libc::socklen_t;
        if unsafe{libc::getsockopt(stream.as_raw_fd(),libc::SOL_SOCKET,libc::SO_PEERCRED,(&mut cred as *mut libc::ucred).cast(),&mut len)}!=0 {return None;}cred.pid};
    #[cfg(not(any(target_os="macos",target_os="linux",windows)))]
    return None;
    #[cfg(windows)]
    let pid=ox_native::peer_pid(stream)?;
    #[cfg(any(target_os="macos",target_os="linux",windows))]
    {let pid=u32::try_from(pid).ok().filter(|pid|*pid>0)?;Some((pid,super::process_identity::sample(pid).ok()?))}
}
enum Pending {Connect,User {id:String,subscribe:Option<String>,refresh:Option<serde_json::Value>},Poll {session:String,after:u64},Disconnect}
pub(super) const MODEL_REFRESH:Duration=Duration::from_secs(20);
enum Refresh {Running(std::sync::mpsc::Receiver<serde_json::Value>,Instant),Ended(serde_json::Value)}
fn refresh_models(wake:std::sync::Arc<super::wake::PollWake>)->std::sync::mpsc::Receiver<serde_json::Value> {
    let (sender,receiver)=std::sync::mpsc::channel();
    let _=std::thread::Builder::new().name("ox-model-refresh".into()).spawn(move||{let _=sender.send(crate::models::refresh_all());wake.notify();});
    receiver
}
enum Outgoing {Owned(Vec<u8>),Shared(super::progress::Frame)}
impl Outgoing {
    fn bytes(&self)->&[u8] {match self {Self::Owned(b)=>b,Self::Shared(f)=>f.bytes()}}
    fn len(&self)->usize {self.bytes().len()}
}
struct Client {socket:UnixStream,readable:bool,decoder:JsonlDecoder,out:VecDeque<Outgoing>,offset:usize,bytes:usize,
    subscription:Option<super::progress::Subscription>,poll_at:Instant,owner:Option<u64>,pending:Option<Pending>,deferred:VecDeque<Request>,
    read_pending:Option<Pending>,read_deferred:VecDeque<Request>,closing:bool,refresh:Option<(String,Refresh)>}
impl Client {
    fn close(&mut self) {self.closing=true;self.subscription=None;self.deferred.clear();self.read_deferred.clear();let _=self.socket.shutdown(std::net::Shutdown::Both);}
    fn send(&mut self,value:&serde_json::Value)->bool {
        let Ok(line)=ox_host_wire::serialize_json_line(value) else {return false;};
        self.bytes+=line.len();self.out.push_back(Outgoing::Owned(line.into_bytes()));true
    }
    fn send_frame(&mut self,frame:&super::progress::Frame) {
        self.bytes+=frame.len();self.out.push_back(Outgoing::Shared(frame.clone()));
    }
    fn flush(&mut self)->bool {
        let Some(front)=self.out.front() else {return true;};
        match self.socket.write(&front.bytes()[self.offset..]) {
            Ok(0)=>false,
            Ok(n)=>{self.offset+=n;
                if self.offset==front.len() {
                    let front=self.out.pop_front().unwrap();self.bytes-=front.len();self.offset=0;
                }true},
            Err(e) if matches!(e.kind(),std::io::ErrorKind::WouldBlock|std::io::ErrorKind::Interrupted)=>true,
            Err(_)=>false,
        }
    }
}
pub(super) struct Server {
    wake:std::sync::Arc<super::wake::PollWake>,
    readers:Vec<Reader>,actor:Actor, listener:UnixListener, clients:BTreeMap<u64,Client>,
    path:PathBuf, _endpoint:Endpoint,next_client:u64,
    accept_failed:bool,
    accept_ready:bool,
    next_poll:Instant,
    fds:Vec<ox_native::pollfd>,
    remote:RemoteLinks,
}
struct Endpoint {path:PathBuf,device:u64,inode:u64,_root:std::sync::Arc<super::store::HostLock>}
impl Drop for Server {
    fn drop(&mut self) {
        self.remote.close(&self.actor);
    }
}
impl Drop for Endpoint {
    fn drop(&mut self) {
        if ox_native::symlink_metadata(&self.path).is_ok_and(|m|m.dev()==self.device && m.ino()==self.inode && ox_native::is_socket(&m)) {
            let _=fs::remove_file(&self.path);
        }
    }
}
impl Server {
    fn bind_with_idle_exit(config:Config,workers:usize,path:PathBuf,options:Option<RemoteStartupOptions>,idle_exit:bool,store:super::store::Store)->Result<Self,Error> {
        raise_open_files();
        for dir in [&config.root,path.parent().ok_or_else(||Error::Usage("socket parent missing".into()))?] {
            if !dir.is_absolute() {
                return Err(Error::Usage("host root and socket path must be absolute".into()));
            }
        }
        Runtime::validate_open(&config)?;
        let listener=bind_endpoint(&path)?;
        let bound=ox_native::symlink_metadata(&path)?;
        let endpoint=Endpoint {path:path.clone(),device:bound.dev(),inode:bound.ino(),_root:store.pin()};
        ox_native::set_mode(&path,0o600)?;
        listener.set_nonblocking(true)?;
        let links=(!idle_exit || ox_native::home()
            .is_some_and(|home|config.root==ox_native::store(std::path::Path::new(&home)))).then(||path.clone());
        let mut runtime=Runtime::open(config,workers,store)?;
        runtime.model_delegation_endpoint(path.clone());
        if idle_exit && options.is_none() {runtime.enable_idle_exit();}
        let remote=options.map(|options|RemoteStartup::launch(&mut runtime,options));
        let wake=std::sync::Arc::new(super::wake::PollWake::new()?);
        runtime.control().bind_transport(wake.clone());runtime.progress_source().bind_wake(wake.clone());
        let (root,pin)=runtime.read_root();
        let mut readers=vec![Reader::start(root.clone(),pin.clone(),runtime.control(),"ox-reader")?];
        for name in ["ox-history-reader","ox-usage-reader"] {
            if let Ok(reader)=Reader::start(root.clone(),pin.clone(),runtime.control(),name) {
                readers.push(reader);
            }
        }
        let actor=Actor::start(runtime,CLIENTS)?;
        if remote.as_ref().is_some_and(RemoteStartup::held) {actor.close_remote();}
        Ok(Self {wake,readers,actor,listener,clients:BTreeMap::new(),path,_endpoint:endpoint,next_client:0,
            accept_failed:false,accept_ready:true,next_poll:Instant::now(),fds:Vec::new(),
            remote:RemoteLinks::new(remote,links)})
    }
    pub(super) fn wait(&mut self,bound:Duration) {
        let fds=&mut self.fds;
        fds.clear();
        fds.reserve(self.clients.len()+3);
        fds.push(ox_native::pollfd {fd:self.wake.fd(),events:ox_native::POLLIN,revents:0});
        if !self.accept_failed && !self.actor.control.stopping() {
            fds.push(ox_native::pollfd {fd:self.listener.as_raw_fd(),events:ox_native::POLLIN,revents:0});
        }
        let mut timeout=bound;
        let first_client=fds.len();
        let now=Instant::now();
        for client in self.clients.values() {
            if client.closing {continue;}
            let events=ox_native::POLLIN | if client.out.is_empty(){0}else{ox_native::POLLOUT};
            fds.push(ox_native::pollfd {fd:client.socket.as_raw_fd(),events,revents:0});
            if client.subscription.is_some() && client.read_pending.is_none() && client.read_deferred.is_empty() && client.poll_at>now {
                timeout=timeout.min(client.poll_at.saturating_duration_since(now));
            }
            if let Some((_,Refresh::Running(_,deadline)))=&client.refresh {
                timeout=timeout.min(deadline.saturating_duration_since(now));
            }
        }
        let own=fds.len();
        fds.extend(self.remote.poll_fds());
        if fds.len()>own {timeout=timeout.min(Duration::from_millis(100));}
        let ms=timeout.as_millis().saturating_add(u128::from(timeout.subsec_nanos()%1_000_000!=0)).min(i32::MAX as u128) as i32;
        if ox_native::poll(fds,ms)<0 {
            if std::io::Error::last_os_error().kind()!=std::io::ErrorKind::Interrupted {
                std::thread::sleep(timeout);
            }
            return;
        }
        self.accept_ready=first_client==1 || fds[1].revents!=0;
        for (client,fd) in self.clients.values_mut().filter(|c|!c.closing).zip(&fds[first_client..]) {
            client.readable=fd.revents & !ox_native::POLLOUT != 0;
        }
    }
    fn admit(&mut self,socket:UnixStream) {
        if let Some(id)=self.next_client.checked_add(1) {
            self.next_client=id;
            self.clients.insert(id,Client {socket,readable:true,decoder:JsonlDecoder::default(),out:VecDeque::new(),offset:0,bytes:0,
                subscription:None,poll_at:Instant::now(),owner:None,pending:None,deferred:VecDeque::new(),read_pending:None,read_deferred:VecDeque::new(),closing:false,refresh:None});
        }
    }
    fn restore_endpoint(&mut self)->std::io::Result<()> {
        match ox_native::symlink_metadata(&self.path) {
            Err(error) if error.kind()==std::io::ErrorKind::NotFound=>{},
            _=>return Ok(()),
        }
        let listener=UnixListener::bind(&self.path)?;
        let bound=ox_native::symlink_metadata(&self.path)?;
        ox_native::set_mode(&self.path,0o600)?;
        listener.set_nonblocking(true)?;
        self.listener=listener;self._endpoint.device=bound.dev();self._endpoint.inode=bound.ino();
        lib_diagnostic_output::line(format_args!("{}",json!({"type":"endpoint_restored","socket":self.path})));
        Ok(())
    }
    pub(super) fn step(&mut self) {
        self.wake.drain();
        if self.actor.control.stopping() || self.actor.control.quiescing() {self.remote.close(&self.actor);}
        self.remote.step(&self.actor);
        let mut remove=Vec::new();
        for _ in 0..32 {
            let Some(reply)=self.actor.poll() else {break;};
            let Some(c)=self.clients.get_mut(&reply.client) else {continue;};
            match c.pending.take() {
                Some(Pending::Connect)=>match reply.result {
                    Ok(value)=>{c.owner=value["connection"].as_u64();if c.owner.is_none(){c.close();remove.push(reply.client);}},
                    Err(_)=>{c.close();remove.push(reply.client);},
                },
                Some(Pending::Disconnect)=>{c.owner=None;if c.read_pending.is_none(){remove.push(reply.client);}},
                Some(Pending::User {id,subscribe,refresh}) if !c.closing=>{
                    let response=match reply.result {
                        Ok(mut value)=>{if let Some(session)=subscribe {c.subscription=Some(self.actor.progress.subscribe(session,value["next_cursor"].as_u64().unwrap()));c.poll_at=Instant::now();}
                            if let Some(report)=refresh {value["catalogRefresh"]=report;}
                            let mut response=json!({"version":1,"id":id,"ok":true});
                            response["result"]=value;
                            response},
                        Err(error)=>json!({"version":1,"id":id,"ok":false,"error":error}),
                    };
                    if !c.send(&response) {c.close();}
                },
                _=>{},
            }
        }
        let mut replies=self.readers.iter().cycle();
        for index in 0..32 {
            let Some(reply)=replies.by_ref().take(self.readers.len()).find_map(Reader::poll) else {break;};
            if index==31 {self.wake.notify();}
            let Some(c)=self.clients.get_mut(&reply.client) else {continue;};
            let result=if reply.permit.valid(){reply.result}else{Err(ox_host_wire::host::Failure::Unauthorized)};
            match c.read_pending.take() {
                Some(Pending::User {id,subscribe,..}) if !c.closing=>{
                    let response=match result {
                        Ok(value)=>{if let Some(session)=subscribe {c.subscription=Some(self.actor.progress.subscribe(session,value["next_cursor"].as_u64().unwrap()));c.poll_at=Instant::now();}
                            let mut response=json!({"version":1,"id":id,"ok":true});
                            response["result"]=value;
                            response},
                        Err(error)=>json!({"version":1,"id":id,"ok":false,"error":error}),
                    };
                    if !c.send(&response){c.close();}
                },
                Some(Pending::Poll {session,after}) if !c.closing && c.subscription.as_ref().is_some_and(|s|s.session==session && s.cursor==after)=>match result {
                    Ok(page)=>{let next=page["next_cursor"].as_u64().unwrap();if next>after {
                        let more=page["has_more"]==true;
                        if c.send(&json!({"version":1,"type":"committed","result":page})){
                            if let Some(subscription)=&mut c.subscription {subscription.cursor=next;}
                            if more && c.bytes<OUT/2 {c.poll_at=Instant::now();}
                        }else{c.close();}
                    }},
                    Err(error)=>{c.subscription=None;if !c.send(&json!({"version":1,"type":"resync_required","error":error})){c.close();}},
                },_=>{},
            }
        }
        for id in remove {self.clients.remove(&id);}
        if std::mem::replace(&mut self.accept_ready,true) && !self.actor.control.stopping() {
            self.accept_failed=false;
            for _ in 0..ACCEPTS {
                let socket=match self.listener.accept() {
                    Ok((socket,_))=>socket,
                    Err(e) if matches!(e.kind(),std::io::ErrorKind::ConnectionAborted|std::io::ErrorKind::Interrupted)=>continue,
                    Err(e)=>{self.accept_failed=e.kind()!=std::io::ErrorKind::WouldBlock;break;},
                };
                if socket.set_nonblocking(true).is_ok() {
                    self.admit(socket);
                }
            }
        }
        for c in self.clients.values_mut() {
            if c.closing {continue;}
            if !c.flush() {c.close();continue;}
            if !std::mem::replace(&mut c.readable,true) {continue;}
            let mut buffer=[0u8;4096];
            match c.socket.read(&mut buffer) {
                Ok(0)=>{c.close();},
                Ok(n)=>match c.decoder.push(&buffer[..n]) {
                    Err(_)=>c.close(),
                    Ok(lines)=>for line in lines {
                        let response=match Request::decode(&line) {
                            Ok(r)=>{
                                let fast=match (c.owner,&r.command) {
                                    (Some(owner),Command::Hello {})=>match self.actor.control.hello(owner) {
                                        Err(ox_host_wire::host::Failure::Busy)=>None,other=>Some(other),
                                    },
                                    (Some(owner),Command::StopHost {boot})=>Some(self.actor.control.stop_host(owner,boot)),
                                    (Some(owner),Command::RemoteTransport {boot,request})=>match super::remote_control::run(&self.actor,&mut self.remote,owner,boot,request) {
                                        Err(ox_host_wire::host::Failure::Busy)=>None,other=>Some(other),
                                    },
                                    (Some(owner),Command::Cancel {writer,operation})=>match self.actor.control.cancel(owner,writer,operation) {
                                        Ok(Some(value))=>Some(Ok(value)),Ok(None)=>None,Err(e)=>Some(Err(e)),
                                    },_=>None,
                                };
                                if let Some(result)=fast {
                                    match result {Ok(value)=>json!({"version":1,"id":r.id,"ok":true,"result":value}),
                                        Err(error)=>json!({"version":1,"id":r.id,"ok":false,"error":error})}
                                } else if reader::handles(&r.command) && c.owner.is_some() {
                                    c.read_deferred.push_back(r);continue;
                                } else if !self.actor.control.stopping() {
                                    c.deferred.push_back(r);continue;
                                } else {
                                    json!({"version":1,"id":r.id,"ok":false,"error":"busy"})
                                }
                            },
                            Err(error)=>json!({"version":1,"id":null,"ok":false,"error":error}),
                        };
                        if !c.send(&response) {c.close();break;}
                    },
                },
                Err(e) if matches!(e.kind(),std::io::ErrorKind::WouldBlock|std::io::ErrorKind::Interrupted)=>{},
                Err(_)=>c.close(),
            }
        }
        let mut remove=Vec::new();
        let now=Instant::now();
        let next=now+self.actor.control.pause();
        if self.next_poll<=now {
            self.next_poll=next;
            if !self.actor.control.stopping() {let _=self.restore_endpoint();}
        }
        self.next_poll=self.next_poll.min(next);
        for (&client,c) in &mut self.clients {
            c.poll_at=c.poll_at.min(self.next_poll);
            if c.bytes<OUT/2 && c.subscription.as_mut().is_some_and(|s|s.changed()) { c.poll_at=Instant::now(); }
            if c.owner.is_some() && c.deferred.front().is_some_and(|r|reader::handles(&r.command)) {
                if let Some(request)=c.deferred.pop_front() {c.read_deferred.push_back(request);}
            }
            if !c.closing && c.read_pending.is_none() {
                if let Some(connection)=c.owner {
                    if let Some(request)=c.read_deferred.pop_front() {
                        let Request {version,id,command}=request;
                        let subscribe=match &command {Command::Subscribe {session,..}=>Some(session.clone()),_=>None};
                        let reader=match &command {
                            Command::GetSessionUsage {..}=>self.readers[1..].iter().rev().min_by_key(|r|r.pending()),
                            Command::GetHistory {..}|Command::GetSnapshot {counts:true,..}=>self.readers.get(1),
                            _=>None,
                        }.unwrap_or(&self.readers[0]);
                        match reader.send(client,connection,command) {
                            Ok(())=>c.read_pending=Some(Pending::User {id,subscribe,refresh:None}),
                            Err((command,ox_host_wire::host::Failure::Busy))=>c.read_deferred.push_front(Request {version,id,command}),
                            Err((_,error))=>{if !c.send(&json!({"version":1,"id":id,"ok":false,"error":error})){c.close();}},
                        }
                    } else if Instant::now()>=c.poll_at {
                        if let Some((session,after))=c.subscription.as_ref().map(|s|(s.session.clone(),s.cursor)) {
                            match self.readers[0].send(client,connection,Command::Subscribe {session:session.clone(),after}) {
                                Ok(())=>{c.read_pending=Some(Pending::Poll {session,after});c.poll_at=self.next_poll;},
                                Err((_,ox_host_wire::host::Failure::Busy))=>{},
                                Err((_,error))=>{c.subscription=None;if !c.send(&json!({"version":1,"type":"resync_required","error":error})){c.close();}},
                            }
                        }
                    }
                }
            }
            if let Some((id,state))=c.refresh.take() {
                let state=match state {
                    Refresh::Running(report,until)=>match report.try_recv() {
                        Ok(report)=>Refresh::Ended(report),
                        Err(std::sync::mpsc::TryRecvError::Empty) if Instant::now()<until=>Refresh::Running(report,until),
                        Err(_)=>Refresh::Ended(crate::models::refresh_timed_out()),
                    },
                    ended=>ended,
                };
                match (state,c.owner) {
                    _ if c.closing=>{},
                    (Refresh::Ended(report),Some(connection))=>match self.actor.send(Message::Request {client,connection,command:Command::GetHostInfo {refresh_models:false,auto_thinking:false}}) {
                        Ok(())=>c.pending=Some(Pending::User {id,subscribe:None,refresh:Some(report)}),
                        Err(_)=>c.refresh=Some((id,Refresh::Ended(report))),
                    },
                    (state,_)=>c.refresh=Some((id,state)),
                }
            }
            if c.pending.is_some() || c.refresh.is_some() {continue;}
            if c.closing {
                if let Some(connection)=c.owner {
                    if self.actor.send(Message::Disconnect {client,connection}).is_ok(){c.pending=Some(Pending::Disconnect);}
                } else if c.read_pending.is_none() {remove.push(client);}
            } else if let Some(connection)=c.owner {
                if let Some(request)=c.deferred.pop_front() {
                    if let Command::RemoteTransport{boot,request:control}=&request.command {
                        let response=match super::remote_control::run(&self.actor,&mut self.remote,connection,boot,control) {
                            Err(ox_host_wire::host::Failure::Busy)=>{c.deferred.push_front(request);continue;},
                            Ok(value)=>json!({"version":1,"id":request.id,"ok":true,"result":value}),
                            Err(error)=>json!({"version":1,"id":request.id,"ok":false,"error":error}),
                        };
                        if !c.send(&response){c.close();}continue;
                    }
                    if reader::handles(&request.command){c.deferred.push_front(request);continue;}
                    if matches!(&request.command,Command::Hello {}) {
                        let response=match self.actor.control.hello(connection) {
                            Err(ox_host_wire::host::Failure::Busy)=>{c.deferred.push_front(request);continue;},
                            Ok(value)=>json!({"version":1,"id":request.id,"ok":true,"result":value}),
                            Err(error)=>json!({"version":1,"id":request.id,"ok":false,"error":error}),
                        };
                        if !c.send(&response){c.close();}continue;
                    }
                    if matches!(&request.command,Command::GetHostInfo {refresh_models:true,..}) {
                        c.refresh=Some((request.id,Refresh::Running(refresh_models(self.wake.clone()),Instant::now()+MODEL_REFRESH)));continue;
                    }
                    let Request {version,id,command}=request;
                    let subscribe=match &command {Command::Subscribe {session,..}=>Some(session.clone()),_=>None};
                    if let Command::Detach {session}=&command {if c.subscription.as_ref().is_some_and(|s|&s.session==session){c.subscription=None;}}
                    match self.actor.send(Message::Request {client,connection,command}) {
                        Ok(())=>c.pending=Some(Pending::User {id,subscribe,refresh:None}),
                        Err(Message::Request {command,..})=>c.deferred.push_front(Request {version,id,command}),_=>unreachable!(),
                    }
                }
            } else {
                let message=match peer_process(&c.socket) {Some((pid,birth))=>Message::ConnectPeer{client,pid,birth},None=>Message::Connect{client}};
                if self.actor.send(message).is_ok(){c.pending=Some(Pending::Connect);}
            }
        }
        for id in remove {self.clients.remove(&id);}
        let interested=self.clients.values().any(|c|c.subscription.is_some());
        for (session,event) in self.actor.progress.drain_frames(interested) {
            for c in self.clients.values_mut() {
                if c.bytes<=OUT/2 && c.subscription.as_ref().is_some_and(|s|s.session==session) {
                    let empty=c.out.is_empty();
                    c.send_frame(&event);
                    if empty && !c.flush() {c.close();}
                }
            }
        }
    }
}

fn bind_endpoint(path:&std::path::Path)->Result<UnixListener,Error> {
    match UnixListener::bind(path) {
        Err(error) if error.kind()==std::io::ErrorKind::AddrInUse=>{
            let Some((device,inode))=dead_endpoint(path) else {return Err(error.into())};
            if ox_native::symlink_metadata(path).is_ok_and(|m|m.dev()==device && m.ino()==inode) {fs::remove_file(path)?;}
            let listener=UnixListener::bind(path)?;
            lib_diagnostic_output::line(format_args!("{}",json!({"type":"dead_endpoint_replaced","socket":path})));
            Ok(listener)
        }
        bound=>Ok(bound?),
    }
}
fn dead_endpoint(path:&std::path::Path)->Option<(u64,u64)> {
    let socket=ox_native::symlink_metadata(path).ok()?;
    if !ox_native::is_socket(&socket) {return None;}
    crate::endpoint_probe::refused(path).then_some((socket.dev(),socket.ino()))
}

pub(super) fn startup_thinking(provider:&str,model:&str,explicit:Option<String>,configured:&str)->Result<String,Error> {
    if let Some(level)=explicit {
        let level=crate::rpc::parse_thinking_level(&level).map_err(Error::Usage)?;
        return Ok(level);
    }
    if provider == "openrouter" && configured.is_empty() {
        return Ok(crate::models::thinking(provider, model)?.map(|(_, default)| default).unwrap_or_else(|| "default".into()));
    }
    crate::selected_thinking(provider,model,if configured.is_empty(){"off"}else{configured})
}

pub fn run(root:PathBuf,socket:Option<PathBuf>,model:Option<String>,provider:Option<String>,thinking:Option<String>,workers:usize,executor:super::worker::Executor,require_descendant_containment:bool,approval:Option<super::approval_wait::Policy>,peer:ox_host_wire::host::PeerPolicy,graph:ox_host_wire::host::GraphPolicy)->Result<(),Error> {
    run_configured(root,socket,model,provider,thinking,workers,executor,require_descendant_containment,approval,peer,graph,Default::default(),false,None)
}

pub fn run_configured(root:PathBuf,socket:Option<PathBuf>,model:Option<String>,provider:Option<String>,thinking:Option<String>,workers:usize,executor:super::worker::Executor,require_descendant_containment:bool,approval:Option<super::approval_wait::Policy>,peer:ox_host_wire::host::PeerPolicy,graph:ox_host_wire::host::GraphPolicy,delegation:ox_host_wire::delegation::Policy,preserve_on_signal:bool,local_runtime:Option<crate::model_runtime::LocalDescriptor>)->Result<(),Error> {
    run_configured_with_remote(root,socket,model,provider,thinking,workers,executor,require_descendant_containment,approval,peer,graph,delegation,preserve_on_signal,local_runtime,None)
}

pub(crate) fn run_configured_with_remote(root:PathBuf,socket:Option<PathBuf>,model:Option<String>,provider:Option<String>,thinking:Option<String>,workers:usize,executor:super::worker::Executor,require_descendant_containment:bool,approval:Option<super::approval_wait::Policy>,peer:ox_host_wire::host::PeerPolicy,graph:ox_host_wire::host::GraphPolicy,delegation:ox_host_wire::delegation::Policy,preserve_on_signal:bool,local_runtime:Option<crate::model_runtime::LocalDescriptor>,remote:Option<RemoteStartupOptions>)->Result<(),Error> {
    let socket=socket.unwrap_or_else(||root.join(format!("host-{}.sock",&uuid::Uuid::new_v4().to_string()[..8])));
    let opening=std::thread::Builder::new().name("ox-store".into())
        .spawn({let root=root.clone();move || Runtime::open_store(&root)})?;
    let named=provider.is_some() || model.is_some() || thinking.is_some();
    let (provider,model)=if let Some(descriptor)=local_runtime.as_ref() {
        let selected_provider=provider.unwrap_or_else(||"ox-local".into());
        let selected_model=model.unwrap_or_else(||descriptor.model.clone());
        descriptor.validate_pair(&selected_provider,&selected_model)?;
        (selected_provider,selected_model)
    } else {crate::models::boot_pair(provider,model).map_err(|error|Error::Deny(format!("host model unavailable: {error}")))?};
    let configured=crate::models::default_thinking()?.unwrap_or_default();
    let thinking=if local_runtime.is_some() {let selected=thinking.unwrap_or_else(||"off".into());crate::rpc::parse_thinking_level(&selected).map_err(Error::Usage)?;selected} else {startup_thinking(&provider,&model,thinking,&configured)?};
    let is_local=local_runtime.is_some();
    let config=Config {executor,root,provider,model,named,thinking,require_descendant_containment,approval,peer,graph,delegation,local_runtime,
        auth_policy:Default::default(),request_settings:super::ui_transport::default_settings(),file_scope:Default::default(),limits:Default::default(),
        event_bytes:16*1024*1024,auto_retry:true,auto_compact:true,auto_thinking:false,search_path:None,conversation:None};
    let store=opening.join().map_err(|_|Error::Usage("the store could not be opened".into()))??;
    let mut server=Server::bind_with_idle_exit(config,workers,socket,remote,!preserve_on_signal,store)?;
    super::environment::ask_a_new_terminal();
    if !is_local { let _=std::thread::Builder::new().name("ox-model-refresh".into())
        .spawn(|| {
            let report = crate::models::refresh_all();
            lib_diagnostic_output::line(format_args!("{}", json!({"type":"model_refresh","report":report})));
        }); }
    STOP.store(false,Ordering::Relaxed);
    #[cfg(windows)]
    ox_native::on_console_stop(&STOP);
    #[cfg(unix)]
    let old_term=unsafe {libc::signal(libc::SIGTERM,stop_signal as libc::sighandler_t)};
    #[cfg(unix)]
    let old_int=unsafe {libc::signal(libc::SIGINT,stop_signal as libc::sighandler_t)};
    crate::host_output::announce_ready(json!({"type":"host_ready","version":1,"boot":server.actor.control.boot(),"socket":server.path,"pid":std::process::id(),
        "birth":super::process_identity::current().ok(),
        "capabilities":ox_host_wire::host::CAPABILITIES,"progress_subscriptions":true,"worker_executor":executor.placed()}));
    while !server.actor.control.stopping() && !server.actor.control.quiesced() && !server.actor.stopped() && !server.readers.iter().any(Reader::stopped) {
        if STOP.swap(false,Ordering::Relaxed) {
            if preserve_on_signal {server.actor.control.request_quiesce(30_000);} else {server.actor.stop();}
        }
        server.step();server.wait(server.actor.control.pause());
    }
    if !server.actor.control.quiescing() {server.actor.stop();}
    let mut reported=false;
    while !server.actor.stopped() || !server.readers.iter().all(Reader::stopped) {
        if server.actor.stopped(){for reader in &server.readers {reader.request_stop();}}
        server.step();
        if !reported && server.actor.control.shutdown_overdue() {
            lib_diagnostic_output::line(format_args!("host shutdown deadline exceeded: retaining root custody while coordinator/readers/workers remain; completion is not confirmed"));reported=true;
        }
        server.wait(Duration::from_millis(100));
    }
    #[cfg(unix)]
    unsafe {libc::signal(libc::SIGTERM,old_term);libc::signal(libc::SIGINT,old_int);}
    for _ in 0..4 {for client in server.clients.values_mut() {let _=client.flush();}}
    let mut result=server.actor.finish();
    for reader in &mut server.readers {result=result.and(reader.finish());}
    result
}

