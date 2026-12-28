use std::num::{NonZeroU32, NonZeroUsize};

use scheduled_bg_jobs::store::{RangeDirection, RangeRequest, RangeRequestInput};

use super::range::{decode_job_range_entry, finish_range_page};
use crate::RawOrderedJobStoreError;

fn range_request(items: u32, bytes: usize) -> RangeRequest {
    RangeRequest::try_from(RangeRequestInput {
        start: None,
        end: None,
        direction: RangeDirection::Forward,
        item_limit: NonZeroU32::new(items).expect("positive item limit"),
        byte_limit: NonZeroUsize::new(bytes).expect("positive byte limit"),
        continuation: None,
    })
    .expect("valid range")
}

#[test]
fn given_sparse_rows_when_finishing_then_capacity_tracks_the_native_page() {
    let request = range_request(256, 4096);
    for count in [0u8, 1, 3] {
        let rows = (0..count).map(|index| decode_job_range_entry(vec![index], vec![1], 1));
        let page = finish_range_page(&request, rows, false).expect("sparse page");
        assert_eq!(page.entries.len(), usize::from(count));
        assert_eq!(page.entries.capacity(), usize::from(count));
        assert!(page.continuation.is_none());
    }
}

#[test]
fn given_lookahead_when_either_limit_is_reached_then_cursor_uses_last_returned_key() {
    for request in [range_request(1, 4096), range_request(256, 2)] {
        let rows = [b"a", b"b"]
            .into_iter()
            .map(|key| decode_job_range_entry(key.to_vec(), vec![1], 1));
        let page = finish_range_page(&request, rows, false).expect("limited page");
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.continuation.expect("cursor").as_bytes(), b"a");
    }
}

#[test]
fn given_no_rows_when_backend_reports_more_then_continuation_is_rejected() {
    assert!(matches!(
        finish_range_page(&range_request(256, 4096), [], true),
        Err(RawOrderedJobStoreError::Corrupt(
            "scheduled job range continuation"
        ))
    ));
}

#[test]
fn given_an_owned_row_key_when_decoded_then_the_page_reuses_its_buffer() {
    let key = b"job-key".to_vec();
    let buffer = key.as_ptr();
    let row = decode_job_range_entry(key, vec![1], 1);
    let page = finish_range_page(&range_request(256, 4096), [row], false).expect("one job");
    assert_eq!(page.entries[0].key.as_bytes().as_ptr(), buffer);
}

#[test]
fn given_an_empty_key_when_decoded_then_the_page_rejects_corrupt_data() {
    let row = decode_job_range_entry(Vec::new(), vec![1], 1);
    assert!(matches!(
        finish_range_page(&range_request(256, 4096), [row], false),
        Err(RawOrderedJobStoreError::Corrupt("scheduled job range key"))
    ));
}
