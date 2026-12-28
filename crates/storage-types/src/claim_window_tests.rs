use std::num::NonZeroU32;

use crate::ClaimSlot;

#[test]
fn claim_slots_are_aligned_and_return_a_full_batch_if_possible() {
    for limit in 1..=10 {
        for rotation in 0..32 {
            let slot = ClaimSlot {
                limit: NonZeroU32::new(limit).unwrap(),
                rotation,
            };
            for observed in 0..32 {
                let positions = slot.positions(observed);
                assert_eq!(positions.len(), observed.min(limit as usize));
                assert_eq!(positions.start % limit as usize, 0);
                assert!(positions.end <= observed);
                if observed == 2 * limit as usize {
                    assert_eq!(positions.start, (rotation % 2 * limit) as usize);
                }
            }
        }
    }
}
