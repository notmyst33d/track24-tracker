// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Myst33d <myst33d@gmail.com>

use futures::TryStreamExt;
use reqwest::Client as ReqwestClient;
use sqlx::SqlitePool;
use track24::{Client as Track24Client, TrackResponse, TrackResponseInner};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let ntfy_url = format!(
        "{}/{}",
        std::env::var("NTFY_HOST")?,
        std::env::var("NTFY_TOPIC")?
    );
    let ntfy_token = format!("Bearer {}", std::env::var("NTFY_TOKEN")?);

    let client = ReqwestClient::new();
    let mut track_client = Track24Client::new();
    let pool = SqlitePool::connect("sqlite://main.db").await?;

    let mut stream =
        sqlx::query_as::<_, (String, Option<String>)>("SELECT * FROM track").fetch(&pool);
    while let Some((track_number, last_track_state)) = stream.try_next().await? {
        let response = track_client.track(&track_number).await?;

        let last_track_state = if let Some(last_track_state) = last_track_state {
            serde_json::from_str(&last_track_state)?
        } else {
            TrackResponse {
                data: TrackResponseInner { events: vec![] },
            }
        };

        let last_ids: Vec<_> = last_track_state
            .data
            .events
            .iter()
            .map(|v| v.id.clone())
            .collect();
        let diff: Vec<_> = response
            .data
            .events
            .iter()
            .filter(|v| !last_ids.contains(&v.id))
            .collect();

        if diff.is_empty() {
            continue;
        }

        let events = diff
            .into_iter()
            .map(|v| {
                let mut place = "".to_string();
                if !v.operation_place_name.is_empty() {
                    place = format!(" ({})", v.operation_place_name);
                }
                format!(
                    "• {} {} - {}{}",
                    v.operation_date_time, v.service_name, v.operation_attribute, place
                )
            })
            .collect::<Vec<_>>()
            .join("  \n");

        sqlx::query("UPDATE track SET last_track_state = ? WHERE track_number = ?")
            .bind(serde_json::to_string(&response)?)
            .bind(&track_number)
            .execute(&pool)
            .await?;

        client
            .post(&ntfy_url)
            .header("Authorization", &ntfy_token)
            .header("Markdown", "yes")
            .body(format!(
                "**🔄 Новые обновления для трек номера {track_number}:**  \n{events}"
            ))
            .send()
            .await?;
    }

    Ok(())
}
