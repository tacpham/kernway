//! What the `json` workload deserializes and serializes — one definition shared
//! by all three servers, so each does exactly the same serde work and returns
//! byte-identical bodies.

use serde::{Deserialize, Serialize};

/// The request body the load driver POSTs to `/json`.
#[derive(Deserialize)]
pub struct Order {
    pub id: u64,
    pub customer: String,
    pub email: String,
    pub items: Vec<Item>,
    pub express: bool,
}

#[derive(Deserialize)]
pub struct Item {
    pub sku: String,
    pub qty: u32,
    pub price: f64,
}

/// The reply: computed from the order, so the handler cannot skip the parse.
#[derive(Serialize)]
pub struct Receipt {
    pub id: u64,
    pub customer: String,
    pub lines: usize,
    pub units: u32,
    pub total: f64,
    pub express: bool,
}

impl Receipt {
    pub fn for_order(order: Order) -> Receipt {
        Receipt {
            id: order.id,
            lines: order.items.len(),
            units: order.items.iter().map(|i| i.qty).sum(),
            total: order.items.iter().map(|i| f64::from(i.qty) * i.price).sum(),
            customer: order.customer,
            express: order.express,
        }
    }
}

/// The `/plaintext` body.
pub const HELLO: &str = "Hello, World!";
