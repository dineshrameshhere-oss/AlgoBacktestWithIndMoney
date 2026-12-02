use bhav_data::stream::{OrderedChunkBuffer, OrderedPushError};

#[test]
fn chunks_are_emitted_only_in_sequence_order() {
    let mut buffer = OrderedChunkBuffer::new(0, 3);
    assert_eq!(buffer.push(2, "third"), Ok(Vec::<&str>::new()));
    assert_eq!(buffer.push(1, "second"), Ok(Vec::<&str>::new()));
    assert_eq!(
        buffer.push(0, "first"),
        Ok(vec!["first", "second", "third"])
    );
    assert_eq!(buffer.next_sequence(), 3);
}

#[test]
fn out_of_order_storage_is_bounded_and_rejected_items_can_be_retried() {
    let mut buffer = OrderedChunkBuffer::new(0, 1);
    assert_eq!(buffer.push(2, "third"), Ok(Vec::<&str>::new()));
    assert!(matches!(
        buffer.push(3, "fourth"),
        Err(OrderedPushError::AtCapacity {
            sequence: 3,
            item: "fourth"
        })
    ));
    assert_eq!(buffer.push(0, "first"), Ok(vec!["first"]));
    assert_eq!(buffer.push(1, "second"), Ok(vec!["second", "third"]));
    assert_eq!(buffer.push(3, "fourth"), Ok(vec!["fourth"]));
}

#[test]
fn duplicate_and_already_emitted_sequences_are_rejected_without_losing_items() {
    let mut buffer = OrderedChunkBuffer::new(4, 2);
    assert_eq!(buffer.push(6, "six"), Ok(Vec::<&str>::new()));
    assert!(matches!(
        buffer.push(6, "duplicate"),
        Err(OrderedPushError::Duplicate {
            sequence: 6,
            item: "duplicate"
        })
    ));
    assert_eq!(buffer.push(4, "four"), Ok(vec!["four"]));
    assert_eq!(buffer.push(5, "five"), Ok(vec!["five", "six"]));
    assert!(matches!(
        buffer.push(5, "late"),
        Err(OrderedPushError::AlreadyEmitted {
            sequence: 5,
            item: "late"
        })
    ));
}
