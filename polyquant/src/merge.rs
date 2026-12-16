use crate::D;
use anyhow::{Result, ensure};
#[derive(Debug)]
pub struct Pending {
    pub qty: D,
    pub due: i64,
    pub cost: D,
}
impl Pending {
    pub fn request(confirmed: [D; 2], due: i64, cost: D) -> Result<Self> {
        let qty = confirmed[0].min(confirmed[1]);
        ensure!(qty > cost && cost >= D::ZERO, "no full set");
        Ok(Self { qty, due, cost })
    }
    pub fn settle(self, balances: &mut [D; 2], cash: &mut D, ms: i64, received: D) -> Result<()> {
        ensure!(
            ms >= self.due
                && received == self.qty - self.cost
                && balances.iter().all(|q| *q >= self.qty),
            "merge unconfirmed"
        );
        for b in balances {
            *b -= self.qty
        }
        *cash += received;
        Ok(())
    }
}
