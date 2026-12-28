use bytes::Bytes;

use super::{FrameHeader, FrameReader, MessageKind, ProtocolFault, ProtocolVersion};
use crate::constants::MAX_ENTRY_BYTES;

#[test]
fn every_recorded_frame_decodes_at_each_compatible_version() {
    let mut kinds = std::collections::BTreeSet::new();
    let samples = crate::test_support::recorded_frames();
    assert_eq!(samples.len(), 94);
    for sample in samples {
        let recorded = sample.version;
        let bytes = Bytes::from(hex::decode(sample.hex).unwrap());
        let mut reader = FrameReader::default();
        reader.push(bytes.clone());
        let frame = reader.take_frame().unwrap().unwrap();
        let header = frame.header();
        kinds.insert(header.kind() as u16);
        assert_eq!(header.encode(), bytes[..8]);
        assert_eq!(frame.payload().as_ptr(), bytes[8..].as_ptr());
        assert!(reader.finish().unwrap().is_none());
        for version in 7..=9 {
            let negotiated = ProtocolVersion::negotiate(version, version).unwrap();
            let decoded = frame.decode(negotiated);
            if negotiated < header.kind().minimum_version() {
                assert_eq!(decoded.err(), Some(ProtocolFault::UnsupportedVersion));
                assert_ne!(version, recorded);
            } else {
                let message = decoded.unwrap();
                // Protobuf fields may arrive in any order. Journal bytes are
                // checked separately, without re-encoding the original frame.
                let reparsed = super::WireMessage::decode(header.kind(), message.encode()).unwrap();
                assert!(message == reparsed, "kind {:?}", header.kind());
            }
        }
        assert_eq!(frame.into_bytes(), bytes);
    }
    assert_eq!(kinds.len(), 42);
}

#[test]
fn split_frames_and_a_following_header_do_not_lose_bytes() {
    let bytes = exchange("parentResponse");
    for split in 0..=bytes.len() {
        let mut reader = FrameReader::default();
        let mut restored = Vec::new();
        for chunk in [bytes.slice(..split), bytes.slice(split..)] {
            reader.push(chunk);
            while let Some(frame) = reader.take_frame().unwrap() {
                restored.extend_from_slice(&frame.into_bytes());
            }
        }
        assert!(reader.finish().unwrap().is_none());
        assert_eq!(restored, bytes);
    }
}

#[test]
fn header_rejections_do_not_wait_for_payload() {
    for (kind, flags, length, fault) in [
        (0x40f_u16, 0_u16, 0_u32, ProtocolFault::UnknownKind),
        (3, 0x8000, 0, ProtocolFault::InvalidFlags),
        (0x401, 0x4000, 0, ProtocolFault::InvalidFlags),
        (
            0x401,
            0,
            MAX_ENTRY_BYTES as u32 + 1,
            ProtocolFault::OversizedFrame,
        ),
    ] {
        let mut reader = FrameReader::default();
        reader.push(Bytes::from(
            [
                kind.to_be_bytes().as_slice(),
                &flags.to_be_bytes(),
                &length.to_be_bytes(),
            ]
            .concat(),
        ));
        assert_eq!(reader.take_frame().err(), Some(fault));
    }
    let mut reader = FrameReader::default();
    for byte in [4, 1, 128, 0, 0, 0, 0, 2, 0xff] {
        reader.push(Bytes::from(vec![byte]));
        assert!(reader.take_frame().unwrap().is_none());
        assert_eq!(reader.finish().err(), Some(ProtocolFault::TruncatedFrame));
    }
    reader.push(Bytes::from_static(&[0xff]));
    let frame = reader.take_frame().unwrap().unwrap();
    assert!(frame.requests_ack());
    assert_eq!(
        frame.decode(ProtocolVersion::V7).err(),
        Some(ProtocolFault::InvalidMessage)
    );
    assert_eq!(
        FrameHeader::decode(&[]).err(),
        Some(ProtocolFault::TruncatedFrame)
    );
}

#[test]
fn negotiation_chooses_the_highest_common_version() {
    for (min, max, expected) in [(1, 7, 7), (5, 8, 8), (7, 12, 9), (9, 9, 9)] {
        assert_eq!(
            ProtocolVersion::negotiate(min, max).unwrap() as u32,
            expected
        );
    }
    for (min, max) in [(1, 6), (10, 11), (8, 7)] {
        assert_eq!(
            ProtocolVersion::negotiate(min, max),
            Err(ProtocolFault::UnsupportedVersion)
        );
    }
    assert_eq!(
        MessageKind::GetStateEphemeral.minimum_version(),
        ProtocolVersion::V8
    );
}

#[test]
fn protobuf_bytes_borrow_the_original_network_chunk() {
    let bytes = exchange("echoRequest");
    let mut reader = FrameReader::default();
    reader.push(bytes.clone());
    let start = reader
        .take_frame()
        .unwrap()
        .unwrap()
        .decode(ProtocolVersion::V7)
        .unwrap();
    let super::commands::Decoded::Start(start) = start.0 else {
        panic!("expected start")
    };
    assert_eq!(start.id.as_ptr(), bytes[10..].as_ptr());
    let input = reader
        .take_frame()
        .unwrap()
        .unwrap()
        .decode(ProtocolVersion::V7)
        .unwrap();
    let super::commands::Decoded::Input(input) = input.0 else {
        panic!("expected input")
    };
    let content = input.value.unwrap().content;
    assert!(!content.is_empty());
    assert!(bytes.as_ptr_range().contains(&content.as_ptr()));
}

#[test]
fn missing_required_fields_and_future_affinity_are_rejected() {
    for kind in [
        MessageKind::Start,
        MessageKind::Output,
        MessageKind::Call,
        MessageKind::Signal,
    ] {
        assert_eq!(
            super::WireMessage::decode(kind, Bytes::new()).err(),
            Some(ProtocolFault::InvalidMessage)
        );
    }
    let mut reader = FrameReader::default();
    reader.push(Bytes::from_static(&[
        4, 13, 0, 0, 0, 0, 0, 8, 10, 1, b's', 18, 1, b'h', 104, 1,
    ]));
    let frame = reader.take_frame().unwrap().unwrap();
    assert_eq!(
        frame.decode(ProtocolVersion::V8).err(),
        Some(ProtocolFault::UnsupportedVersion)
    );
    assert!(frame.decode(ProtocolVersion::V9).is_ok());
}

#[test]
fn maximum_frame_survives_split_body_and_unknown_fields() {
    let mut bytes = vec![0, 3, 0, 0];
    bytes.extend_from_slice(&(MAX_ENTRY_BYTES as u32).to_be_bytes());
    // Unknown varint fields on an otherwise empty End.
    bytes.extend([8, 1].into_iter().cycle().take(MAX_ENTRY_BYTES));
    let bytes = Bytes::from(bytes);
    let mut reader = FrameReader::default();
    for chunk in bytes.chunks(8192) {
        reader.push(Bytes::copy_from_slice(chunk));
        if let Some(frame) = reader.take_frame().unwrap() {
            assert!(frame.decode(ProtocolVersion::V7).is_ok());
            assert_eq!(frame.into_bytes(), bytes);
            reader.finish().unwrap();
            return;
        }
    }
    panic!("missing frame");
}

fn exchange(name: &str) -> Bytes {
    let samples: serde_json::Value =
        serde_json::from_str(include_str!("../../fixtures/exchanges.json")).unwrap();
    hex::decode(samples[name].as_str().unwrap()).unwrap().into()
}
