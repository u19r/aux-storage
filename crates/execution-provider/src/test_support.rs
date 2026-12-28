//! Captured SDK frames for provider, storage and simulation tests.

use crate::wire::Frame;

#[derive(serde::Deserialize)]
pub(crate) struct RecordedFrame {
    #[cfg(test)]
    pub(crate) version: u32,
    #[serde(borrow)]
    pub(crate) hex: &'static str,
    name: Option<&'static str>,
}

pub(crate) fn recorded_frames() -> Vec<RecordedFrame> {
    serde_json::from_str(include_str!("../fixtures/protocol-frames.json")).unwrap()
}

pub fn recorded_frame(name: &str) -> Frame {
    let sample = recorded_frames()
        .into_iter()
        .find(|sample| sample.name == Some(name))
        .unwrap_or_else(|| panic!("missing recorded frame {name}"));
    Frame::from_bytes(hex::decode(sample.hex).unwrap().into()).unwrap()
}
