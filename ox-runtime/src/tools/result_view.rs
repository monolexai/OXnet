use super::{OutputArtifact, ToolOutput, ToolStatus};
use serde::{ser::{SerializeMap, SerializeSeq}, Serialize, Serializer};
use serde_json::Value;

#[derive(Clone, Copy)]
pub(crate) enum OutcomeView<'a> {
    Legacy(&'a Value),
    Native(&'a ToolOutput, Option<&'a str>),
}
#[derive(Clone, Copy)]
pub(crate) enum ContentView<'a> {Legacy(&'a Value), Native(&'a ToolOutput, bool)}
pub(crate) struct PaintedOutcome<'a>(OutcomeView<'a>);
#[derive(Clone, Copy)]
pub(crate) enum ExitView<'a> {Legacy(&'a Value), Native(Option<i32>)}
#[derive(Clone, Copy)]
pub(crate) enum ArtifactView<'a> {Legacy(&'a Value), Native(&'a [OutputArtifact])}
#[derive(Clone, Copy)]
pub(crate) enum DisplayView<'a> {Legacy(&'a Value), Native(&'a str)}

impl ToolOutput {
    pub(crate) fn view<'a>(&'a self, decision: Option<&'a str>) -> OutcomeView<'a> {
        OutcomeView::Native(self, decision)
    }
}
impl<'a> OutcomeView<'a> {
    pub fn status(self) -> Option<&'a str> {match self {
        Self::Legacy(v)=>v.get("status").and_then(Value::as_str),
        Self::Native(out,_)=>Some(match out.status {
            ToolStatus::Succeeded=>"succeeded",ToolStatus::Failed=>"failed",ToolStatus::Denied=>"denied",
            ToolStatus::Cancelled=>"cancelled",ToolStatus::TimedOut=>"timed_out",ToolStatus::Uncertain=>"uncertain",
        }),
    }}
    pub fn approval_decision(self) -> Option<Option<&'a str>> {match self {
        Self::Legacy(v)=>v.get("approvalDecision").map(Value::as_str),Self::Native(_,decision)=>decision.map(Some),
    }}
    pub fn content(self) -> ContentView<'a> {match self {Self::Legacy(v)=>ContentView::Legacy(&v["content"]),Self::Native(out,_)=>ContentView::Native(out,false)}}
    pub fn painted(self)->PaintedOutcome<'a> {PaintedOutcome(self)}
    pub fn exit_code(self) -> ExitView<'a> {match self {Self::Legacy(v)=>ExitView::Legacy(&v["exitCode"]),Self::Native(out,_)=>ExitView::Native(out.exit_code)}}
    pub fn artifacts(self) -> Option<ArtifactView<'a>> {match self {
        Self::Legacy(v)=>v.get("artifacts").map(ArtifactView::Legacy),
        Self::Native(out,_)=>(!out.artifacts.is_empty()).then_some(ArtifactView::Native(&out.artifacts)),
    }}
    pub fn details(self) -> Option<&'a Value> {match self {
        Self::Legacy(v)=>v.get("details"),Self::Native(out,_)=>out.details.as_ref(),
    }}
    pub fn display_output(self) -> Option<DisplayView<'a>> {match self {
        Self::Legacy(v)=>v.get("displayOutput").map(DisplayView::Legacy),
        Self::Native(out,_)=>out.display_output.as_ref().map(|text|DisplayView::Native(text.as_str())),
    }}
    pub fn display_matches(self, message:&Value)->bool {match (self.display_output(),message.get("displayOutput")) {
        (None,None)=>true,(Some(DisplayView::Legacy(expected)),Some(actual))=>expected==actual,
        (Some(DisplayView::Native(expected)),Some(actual))=>actual.as_str()==Some(expected),_=>false,
    }}
}
impl Serialize for DisplayView<'_> {
    fn serialize<S:Serializer>(&self,s:S)->Result<S::Ok,S::Error> {match self {Self::Legacy(v)=>v.serialize(s),Self::Native(v)=>v.serialize(s)}}
}
impl ContentView<'_> {
    pub fn matches(self, value:&Value)->bool {match self {
        Self::Legacy(v)=>v==value,
        Self::Native(out,painted)=>{
            let Some(blocks)=value.as_array().filter(|v|v.len()==1+out.images.len()) else {return false;};
            let first=&blocks[0];
            let text=if painted {out.display_output.as_ref().unwrap_or(&out.text)}else{&out.text};
            if first.as_object().map(|v|v.len())!=Some(2) || first["type"]!="text" || first["text"].as_str()!=Some(text.as_str()) {return false;}
            blocks[1..].iter().zip(&out.images).all(|(v,image)|v.as_object().map(|v|v.len())==Some(3)
                && v["type"]=="image" && v["data"].as_str()==Some(image.data.as_str()) && v["mimeType"].as_str()==Some(image.mime_type.as_str()))
        },
    }}
}
impl ExitView<'_> {
    pub fn matches(self,value:&Value)->bool {match self {Self::Legacy(v)=>v==value,Self::Native(Some(n))=>value.as_i64()==Some(i64::from(n)),Self::Native(None)=>value.is_null()}}
}
impl Serialize for ExitView<'_> {
    fn serialize<S:Serializer>(&self,s:S)->Result<S::Ok,S::Error> {match self {Self::Legacy(v)=>v.serialize(s),Self::Native(v)=>v.serialize(s)}}
}
#[derive(Serialize)]
struct TextBlock<'a> {text:&'a str,#[serde(rename="type")]kind:&'static str}
#[derive(Serialize)]
struct ImageBlock<'a> {data:&'a str,#[serde(rename="mimeType")]mime_type:&'a str,#[serde(rename="type")]kind:&'static str}
#[derive(Serialize)]
struct ArtifactBlock<'a> {bytes:u64,path:&'a str,sha256:&'a str}
impl Serialize for ArtifactView<'_> {
    fn serialize<S:Serializer>(&self,s:S)->Result<S::Ok,S::Error> {match self {
        Self::Legacy(v)=>v.serialize(s),
        Self::Native(values)=>{
            let mut seq=s.serialize_seq(Some(values.len()))?;
            for value in *values {seq.serialize_element(&ArtifactBlock {bytes:value.bytes,path:&value.path,sha256:&value.sha256})?;}
            seq.end()
        },
    }}
}
impl Serialize for ContentView<'_> {
    fn serialize<S:Serializer>(&self,s:S)->Result<S::Ok,S::Error> {match self {
        Self::Legacy(v)=>v.serialize(s),
        Self::Native(out,painted)=>{
            let mut seq=s.serialize_seq(Some(1+out.images.len()))?;
            let text=if *painted {out.display_output.as_ref().unwrap_or(&out.text)}else{&out.text};
            seq.serialize_element(&TextBlock {text:text.as_str(),kind:"text"})?;
            for image in &out.images {seq.serialize_element(&ImageBlock {data:&image.data,mime_type:&image.mime_type,kind:"image"})?;}
            seq.end()
        },
    }}
}
impl Serialize for OutcomeView<'_> {
    fn serialize<S:Serializer>(&self,s:S)->Result<S::Ok,S::Error> {self.serialize_as(s,false)}
}
impl Serialize for PaintedOutcome<'_> {
    fn serialize<S:Serializer>(&self,s:S)->Result<S::Ok,S::Error> {self.0.serialize_as(s,true)}
}
impl OutcomeView<'_> {
    fn serialize_as<S:Serializer>(&self,s:S,painted:bool)->Result<S::Ok,S::Error> {match self {
        Self::Legacy(v) if painted && v.get("displayOutput").is_some_and(Value::is_string)=>{
            let mut display=(*v).clone();crate::ui_output::result(&mut display);display.serialize(s)
        },
        Self::Legacy(v)=>v.serialize(s),
        Self::Native(out,decision)=>{
            let mut map=s.serialize_map(None)?;
            if let Some(reason)=decision {map.serialize_entry("approvalDecision",reason)?;}
            if !out.artifact_errors.is_empty() {map.serialize_entry("artifactErrors",&out.artifact_errors)?;}
            if !out.artifacts.is_empty() {map.serialize_entry("artifacts",&ArtifactView::Native(&out.artifacts))?;}
            map.serialize_entry("content",&ContentView::Native(out,painted))?;
            if let Some(details)=&out.details {map.serialize_entry("details",details)?;}
            if !painted {if let Some(display)=self.display_output() {map.serialize_entry("displayOutput",&display)?;}}
            map.serialize_entry("exitCode",&out.exit_code)?;
            map.serialize_entry("status",&out.status)?;
            map.end()
        },
    }}
}

