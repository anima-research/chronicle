//! Fractional numbers come back bit for bit, in a value and in a list, after
//! edits, full copies and a reopen.

use chronicle::{StateOperation, StateRegistration, StateStrategy, Store, StoreConfig};
use serde_json::{json, Value};
use tempfile::TempDir;

const COUNT: usize = 10_000;

/// Fractions between 0 and 1, times in ms with a fraction, sums of prices, and
/// doubles of any size.
fn numbers() -> Vec<f64> {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut numbers = vec![0.09090909090909091, f64::MIN_POSITIVE, 5e-324, f64::MAX, -0.0];
    while numbers.len() < COUNT {
        let unit = (next() >> 11) as f64 / (1u64 << 53) as f64;
        let number = match numbers.len() % 4 {
            0 => unit,
            1 => 1.7e12 + unit * 1e11,
            2 => (0..9).map(|_| (next() % 1000) as f64 / 10_000.0).sum(),
            _ => f64::from_bits(next()),
        };
        if number.is_finite() {
            numbers.push(number);
        }
    }
    numbers
}

/// The numbers in `{"n":...}` entries, read by the standard library, which
/// reads exactly. Read by serde_json, a wrong one could be the test's own.
fn bits(json: &[u8]) -> Vec<u64> {
    let text = std::str::from_utf8(json).unwrap();
    let numbers = text.split(r#""n":"#).skip(1).map(|rest| &rest[..rest.find('}').unwrap()]);
    numbers.map(|number| number.parse::<f64>().unwrap().to_bits()).collect()
}

#[test]
fn fractions_come_back_bit_for_bit() {
    let dir = TempDir::new().unwrap();
    let config = || StoreConfig { path: dir.path().join("store"), ..Default::default() };
    let entry = |n: f64| serde_json::to_vec(&json!({ "n": n })).unwrap();
    let mut numbers = numbers();
    let store = Store::create(config()).unwrap();
    for (id, strategy) in [
        ("value", StateStrategy::Snapshot),
        ("list", StateStrategy::AppendLog { delta_snapshot_every: 50, full_snapshot_every: 10 }),
    ] {
        store.register_state(StateRegistration { id: id.into(), strategy, initial_value: None }).unwrap();
    }
    for &n in &numbers {
        store.update_state("list", StateOperation::Append(entry(n))).unwrap();
    }
    for index in (0..COUNT).step_by(7) {
        numbers[index] = numbers[(index * 31 + 5) % COUNT];
        store.update_state("list", StateOperation::Edit { index, new_value: entry(numbers[index]) }).unwrap();
    }
    let all: Vec<Value> = numbers.iter().map(|&n| json!({ "n": n })).collect();
    store.update_state("value", StateOperation::Set(serde_json::to_vec(&all).unwrap())).unwrap();

    let expected: Vec<u64> = numbers.iter().map(|n| n.to_bits()).collect();
    let check = |store: &Store, when: &str| {
        assert!(bits(&store.get_state("value").unwrap().unwrap()) == expected, "value, {when}");
        assert!(bits(&store.get_state("list").unwrap().unwrap()) == expected, "list, {when}");
        assert!(bits(&store.get_state_tail("list", 300).unwrap().unwrap()) == expected[COUNT - 300..], "tail, {when}");
        for index in (0..COUNT).step_by(501) {
            let item = store.get_state_item("list", index).unwrap().unwrap();
            assert_eq!(bits(&item), [expected[index]], "item {index}, {when}");
        }
    };
    check(&store, "as written");
    store.sync().unwrap();
    drop(store);
    check(&Store::open(config()).unwrap(), "after a reopen");
}
