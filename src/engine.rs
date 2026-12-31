use shakmaty::uci::UciMove;
use shakmaty::{CastlingMode, Chess, Color, Move, Position, Role, Square};

pub struct Engine {
    pub board: Chess,
    pub my_color: Color,
}

impl Engine {
    pub fn choose_move(&self) -> Option<Move> {
        self.board.legal_moves().into_iter().next()
    }

    pub fn parse_and_take_move(
        &mut self,
        from: Square,
        to: Square,
        promotion: Option<Role>,
    ) -> Result<(), &'static str> {
        let uci = UciMove::Normal {
            from,
            to,
            promotion,
        };
        let m = uci
            .to_move(&self.board)
            .map_err(|_| "illegal chess move")?;
        self.take_move(&m)
    }

    pub fn take_move(&mut self, m: &Move) -> Result<(), &'static str> {
        if !self.board.is_legal(m) {
            return Err("illegal chess move");
        }
        self.board.play_unchecked(m);
        Ok(())
    }

    pub fn move_to_uci(&self, m: &Move) -> UciMove {
        m.to_uci(CastlingMode::Standard)
    }
}

impl Default for Engine {
    fn default() -> Self {
        Engine {
            board: Chess::default(),
            my_color: Color::Black,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_illegal_move_without_panicking() {
        let mut eng = Engine::default();
        assert!(eng.parse_and_take_move(Square::A1, Square::H8, None).is_err());
    }

    #[test]
    fn accepts_legal_move() {
        let mut eng = Engine::default();
        let legal = eng.choose_move().expect("initial position has legal moves");
        assert!(eng.take_move(&legal).is_ok());
    }

    #[test]
    fn accepts_e2e4_uci_move() {
        let mut eng = Engine::default();
        assert!(eng.parse_and_take_move(Square::E2, Square::E4, None).is_ok());
    }
}


