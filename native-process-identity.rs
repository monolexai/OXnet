pub fn current()->Result<String,String> {sample(std::process::id())}
#[cfg(target_os="macos")]
pub fn sample(pid:u32)->Result<String,String> {
    if pid==0 || pid>i32::MAX as u32 {return Err("invalid process id".into());}
    let mut info:libc::proc_bsdinfo=unsafe {std::mem::zeroed()};
    let size=std::mem::size_of_val(&info) as i32;
    let n=unsafe {libc::proc_pidinfo(pid as i32,libc::PROC_PIDTBSDINFO,0,&mut info as *mut _ as *mut libc::c_void,size)};
    if n!=size || info.pbi_status==5 {return Err("live process birth unavailable".into());}
    Ok(format!("macos-proc-start:v1:{}:{}",info.pbi_start_tvsec,info.pbi_start_tvusec))
}
#[cfg(target_os="linux")]
pub fn sample(pid:u32)->Result<String,String> {
    if pid==0 {return Err("invalid process id".into());}
    let text=std::fs::read_to_string(format!("/proc/{pid}/stat")).map_err(|e|e.to_string())?;
    if text.len()>16384 {return Err("process stat exceeds bound".into());}
    let fields:Vec<_>=text.rsplit_once(") ").ok_or("invalid process stat")?.1.split_whitespace().collect();
    if fields.first()==Some(&"Z") {return Err("process exited".into());}
    Ok(format!("linux-starttime:{}",fields.get(19).ok_or("missing process birth")?))
}
#[cfg(windows)]
pub fn sample(pid:u32)->Result<String,String> {ox_native::process_birth(pid).map_err(|e|e.to_string())}
#[cfg(not(any(target_os="macos",target_os="linux",windows)))]
pub fn sample(_:u32)->Result<String,String> {Err("process birth unsupported".into())}

