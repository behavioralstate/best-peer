use std::collections::{HashSet, VecDeque};

pub struct Recent {
    most: usize,
    order: VecDeque<String>,
    held: HashSet<String>,
}

impl Recent {
    pub fn new(most: usize) -> Self {
        Self {
            most: most.max(1),
            order: VecDeque::new(),
            held: HashSet::new(),
        }
    }

    pub fn insert(&mut self, id: &str) -> bool {
        if self.held.contains(id) {
            return false;
        }
        self.held.insert(id.to_string());
        self.order.push_back(id.to_string());
        while self.order.len() > self.most {
            if let Some(oldest) = self.order.pop_front() {
                self.held.remove(&oldest);
            }
        }
        true
    }

    pub fn contains(&self, id: &str) -> bool {
        self.held.contains(id)
    }

    pub fn len(&self) -> usize {
        self.order.len()
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_is_new_once_and_only_the_most_recent_are_kept() {
        let mut r = Recent::new(2);
        assert!(r.insert("order-1"));
        assert!(!r.insert("order-1"), "heard again");
        assert!(r.insert("order-2"));
        assert!(r.insert("order-3"));
        assert_eq!(r.len(), 2, "the oldest is let go");
        assert!(!r.insert("order-3"));
        assert!(!r.insert("order-2"));
        assert!(r.insert("order-1"), "an id older than the bound is new again");
    }
}
