use futures_core::Stream;
use std::pin::Pin;
use tonic::{transport::Server, Request, Response, Status};

use async_stream::try_stream;
use chess_engine::rust_chess_server::{RustChess, RustChessServer};
use chess_engine::{
    game_message, game_start, promote_piece, ChessMove, GameMessage, Position, PromotePiece,
};

use shakmaty::uci::UciMove;
use shakmaty::{Color, File, Rank, Role, Square};

use log::{info, warn, LevelFilter};
use syslog::{BasicLogger, Facility, Formatter3164};

mod engine;

pub mod chess_engine {
    tonic::include_proto!("rustchess");
}

#[derive(Debug, Default)]
pub struct ChessEngine {}

#[tonic::async_trait]
impl RustChess for ChessEngine {
    type GameStream =
        Pin<Box<dyn Stream<Item = Result<GameMessage, Status>> + Send + 'static>>;

    async fn game(
        &self,
        request: Request<tonic::Streaming<GameMessage>>,
    ) -> Result<Response<Self::GameStream>, Status> {
        let mut chess_eng = engine::Engine::default();
        let mut stream = request.into_inner();

        let output = try_stream! {
            while let Some(game_msg) = stream.message().await? {
                let req = game_msg.request.ok_or_else(|| Status::invalid_argument("missing request"))?;
                match req {
                    game_message::Request::GameStart(msg) => {
                        if msg.player_color == game_start::Color::Black as i32 {
                            chess_eng.my_color = Color::Black;
                        } else {
                            chess_eng.my_color = Color::White;
                            if let Some(chess_move) = chess_eng.choose_move() {
                                let uci = chess_eng.move_to_uci(&chess_move);
                                chess_eng
                                    .take_move(&chess_move)
                                    .map_err(Status::internal)?;
                                yield create_game_msg(uci).map_err(Status::internal)?;
                            } else {
                                return;
                            }
                        }
                    }
                    game_message::Request::ChessMove(msg) => {
                        let (src, dst, promo) = parse_chess_move(msg)
                            .map_err(Status::invalid_argument)?;
                        chess_eng
                            .parse_and_take_move(src, dst, promo)
                            .map_err(Status::invalid_argument)?;
                        match chess_eng.choose_move() {
                            Some(chess_move) => {
                                let uci = chess_eng.move_to_uci(&chess_move);
                                chess_eng
                                    .take_move(&chess_move)
                                    .map_err(Status::internal)?;
                                yield create_game_msg(uci).map_err(Status::internal)?;
                            }
                            None => return,
                        }
                    }
                    _ => warn!("ignoring unsupported game message"),
                }
            }
        };
        Ok(Response::new(Box::pin(output) as Self::GameStream))
    }
}

fn create_game_msg(uci: UciMove) -> Result<GameMessage, &'static str> {
    match uci {
        UciMove::Normal {
            from,
            to,
            promotion,
        } => Ok(GameMessage {
            request: Some(game_message::Request::ChessMove(ChessMove {
                original_position: Some(Position {
                    file: usize::from(from.file()) as u32,
                    rank: usize::from(from.rank()) as u32,
                }),
                new_position: Some(Position {
                    file: usize::from(to.file()) as u32,
                    rank: usize::from(to.rank()) as u32,
                }),
                promote_piece: promotion.map(role_to_promote_piece),
            })),
        }),
        _ => Err("unsupported move type"),
    }
}

fn position_to_square(pos: Position) -> Result<Square, &'static str> {
    let file = File::try_from(pos.file).map_err(|_| "file out of bounds")?;
    let rank = Rank::try_from(pos.rank).map_err(|_| "rank out of bounds")?;
    Ok(Square::from_coords(file, rank))
}

fn parse_chess_move(chess_move: ChessMove) -> Result<(Square, Square, Option<Role>), &'static str> {
    let original_position = chess_move
        .original_position
        .ok_or("missing original_position")?;
    let new_position = chess_move.new_position.ok_or("missing new_position")?;
    let src = position_to_square(original_position)?;
    let dst = position_to_square(new_position)?;
    Ok((src, dst, promote_piece_to_role(chess_move.promote_piece)))
}

fn promote_piece_to_role(p: Option<PromotePiece>) -> Option<Role> {
    let piece = p?.piece;
    match piece {
        x if x == promote_piece::Piece::Queen as i32 => Some(Role::Queen),
        x if x == promote_piece::Piece::Rook as i32 => Some(Role::Rook),
        x if x == promote_piece::Piece::Bishop as i32 => Some(Role::Bishop),
        x if x == promote_piece::Piece::Knight as i32 => Some(Role::Knight),
        _ => None,
    }
}

fn role_to_promote_piece(role: Role) -> PromotePiece {
    let piece = match role {
        Role::Queen => promote_piece::Piece::Queen as i32,
        Role::Rook => promote_piece::Piece::Rook as i32,
        Role::Bishop => promote_piece::Piece::Bishop as i32,
        Role::Knight => promote_piece::Piece::Knight as i32,
        _ => promote_piece::Piece::None as i32,
    };
    PromotePiece { piece }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let formatter = Formatter3164 {
        facility: Facility::LOG_USER,
        hostname: None,
        process: "chessengine".into(),
        pid: std::process::id(),
    };

    if let Ok(logger) = syslog::unix(formatter) {
        let _ = log::set_boxed_logger(Box::new(BasicLogger::new(logger)))
            .map(|()| log::set_max_level(LevelFilter::Info));
    }

    info!("starting chessengine server on [::1]:50051");

    let addr = "[::1]:50051".parse()?;
    let engine = ChessEngine::default();

    Server::builder()
        .add_service(RustChessServer::new(engine))
        .serve(addr)
        .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_missing_or_oob_positions() {
        let missing = ChessMove {
            original_position: None,
            new_position: Some(Position { file: 0, rank: 1 }),
            promote_piece: None,
        };
        assert!(parse_chess_move(missing).is_err());

        let oob = ChessMove {
            original_position: Some(Position { file: 8, rank: 0 }),
            new_position: Some(Position { file: 0, rank: 1 }),
            promote_piece: None,
        };
        assert!(parse_chess_move(oob).is_err());
    }

    #[test]
    fn parses_valid_move() {
        let valid = ChessMove {
            original_position: Some(Position { file: 4, rank: 1 }),
            new_position: Some(Position { file: 4, rank: 3 }),
            promote_piece: None,
        };
        let (src, dst, promo) = parse_chess_move(valid).expect("valid move");
        assert_eq!(src, Square::E2);
        assert_eq!(dst, Square::E4);
        assert_eq!(promo, None);
    }
}


