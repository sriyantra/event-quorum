use std::cell::RefCell;
use std::rc::Rc;

use consensus::Commit;

use crate::core::Block;

pub trait Storage<P> {
    fn blocks(&self) -> Vec<(Block<P>, Commit)>;
    fn append(&mut self, block: &Block<P>, commit: &Commit);
    fn snapshot(&self) -> Option<Vec<u8>>;
    fn save_snapshot(&mut self, bytes: &[u8]);
}

struct Disk<P> {
    blocks: Vec<(Block<P>, Commit)>,
    snapshot: Option<Vec<u8>>,
}

pub struct MemStorage<P>(Rc<RefCell<Disk<P>>>);

impl<P> Clone for MemStorage<P> {
    fn clone(&self) -> Self {
        Self(Rc::clone(&self.0))
    }
}

impl<P> Default for MemStorage<P> {
    fn default() -> Self {
        Self(Rc::new(RefCell::new(Disk {
            blocks: Vec::new(),
            snapshot: None,
        })))
    }
}

impl<P: Clone> Storage<P> for MemStorage<P> {
    fn blocks(&self) -> Vec<(Block<P>, Commit)> {
        self.0.borrow().blocks.clone()
    }

    fn append(&mut self, block: &Block<P>, commit: &Commit) {
        self.0
            .borrow_mut()
            .blocks
            .push((block.clone(), commit.clone()));
    }

    fn snapshot(&self) -> Option<Vec<u8>> {
        self.0.borrow().snapshot.clone()
    }

    fn save_snapshot(&mut self, bytes: &[u8]) {
        self.0.borrow_mut().snapshot = Some(bytes.to_vec());
    }
}
