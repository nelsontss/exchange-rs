//! Engine pod: hosts symbol actors, each owning one matching engine and its
//! WAL, sequence and checkpoint.

#[cfg(test)]
mod tests {
    use matching_engine_rs::{Engine, NewOrder};

    #[test]
    fn matching_engine_links() {
        let mut engine: Engine = Engine::new();
        let order_id = engine.submit(NewOrder::buy(100, 5)).unwrap();
        assert_eq!(order_id.get(), 1);
        assert_eq!(engine.book().best_bid().unwrap().price, 100);
    }
}
