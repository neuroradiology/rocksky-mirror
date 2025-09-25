use anyhow::Error;
use async_nats::connect;
use owo_colors::OwoColorize;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sqlx::{postgres::PgPoolOptions, Pool, Postgres};
use std::{
    collections::HashMap,
    env,
    sync::{atomic::AtomicBool, Arc, Mutex},
    thread,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio_stream::StreamExt;

use crate::{
    cache::Cache,
    crypto::decrypt_aes_256_ctr,
    rocksky::{scrobble, update_library},
    types::{
        album_tracks::AlbumTracks,
        currently_playing::{Album, Artist, CurrentlyPlaying},
        spotify_token::SpotifyTokenWithEmail,
        token::AccessToken,
    },
};

pub mod cache;
pub mod crypto;
pub mod rocksky;
pub mod token;
pub mod types;

pub const BASE_URL: &str = "https://spotify-api.rocksky.app/v1";
pub const MAX_USERS: usize = 100;

#[derive(Serialize, Deserialize, Debug, Clone)]
struct TrackState {
    track_id: String,
    progress_ms: u64,
    scrobbled: bool,
    last_updated: u64,
}

pub async fn run() -> Result<(), Error> {
    let cache = Cache::new()?;
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&env::var("XATA_POSTGRES_URL")?)
        .await?;

    let addr = env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".to_string());
    let nc = connect(&addr).await?;
    println!("Connected to NATS server at {}", addr.bright_green());

    let mut sub = nc.subscribe("rocksky.spotify.user".to_string()).await?;
    println!("Subscribed to {}", "rocksky.spotify.user".bright_green());

    let users = find_spotify_users(&pool, 0, MAX_USERS).await?;
    println!("Found {} users", users.len().bright_green());

    let thread_map: Arc<Mutex<HashMap<String, Arc<AtomicBool>>>> =
        Arc::new(Mutex::new(HashMap::new()));

    for user in users {
        let email = user.0.clone();
        let token = user.1.clone();
        let did = user.2.clone();
        let stop_flag = Arc::new(AtomicBool::new(false));
        let cache = cache.clone();
        let nc = nc.clone();
        let thread_map = Arc::clone(&thread_map);

        thread_map
            .lock()
            .unwrap()
            .insert(email.clone(), Arc::clone(&stop_flag));

        thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            match rt.block_on(async {
                watch_currently_playing(email.clone(), token, did, stop_flag, cache.clone())
                    .await?;
                Ok::<(), Error>(())
            }) {
                Ok(_) => {}
                Err(e) => {
                    println!(
                        "{} Error starting thread for user: {} - {}",
                        format!("[{}]", email).bright_green(),
                        email.bright_green(),
                        e.to_string().bright_red()
                    );
                    // If there's an error, publish a message to restart the thread
                    match rt.block_on(nc.publish("rocksky.spotify.user", email.clone().into())) {
                        Ok(_) => {
                            println!(
                                "{} Published message to restart thread for user: {}",
                                format!("[{}]", email).bright_green(),
                                email.bright_green()
                            );
                        }
                        Err(e) => {
                            println!(
                                "{} Error publishing message to restart thread: {}",
                                format!("[{}]", email).bright_green(),
                                e.to_string().bright_red()
                            );
                        }
                    }
                }
            }
        });
    }

    while let Some(message) = sub.next().await {
        let user_id = String::from_utf8(message.payload.to_vec()).unwrap();
        println!(
            "Received message to restart thread for user: {}",
            user_id.bright_green()
        );

        let mut thread_map = thread_map.lock().unwrap();

        if let Some(stop_flag) = thread_map.get(&user_id) {
            stop_flag.store(true, std::sync::atomic::Ordering::Relaxed);

            let new_stop_flag = Arc::new(AtomicBool::new(false));
            thread_map.insert(user_id.clone(), Arc::clone(&new_stop_flag));

            let user = find_spotify_user(&pool, &user_id).await?;
            if user.is_none() {
                println!(
                    "Spotify user not found: {}, skipping",
                    user_id.bright_green()
                );
                continue;
            }

            let user = user.unwrap();
            let email = user.0.clone();
            let token = user.1.clone();
            let did = user.2.clone();
            let cache = cache.clone();

            thread::spawn(move || {
                let rt = tokio::runtime::Runtime::new().unwrap();
                match rt.block_on(async {
                    watch_currently_playing(
                        email.clone(),
                        token,
                        did,
                        new_stop_flag,
                        cache.clone(),
                    )
                    .await?;
                    Ok::<(), Error>(())
                }) {
                    Ok(_) => {}
                    Err(e) => {
                        println!(
                            "{} Error restarting thread for user: {} - {}",
                            format!("[{}]", email).bright_green(),
                            email.bright_green(),
                            e.to_string().bright_red()
                        );
                    }
                }
            });
            println!("Restarted thread for user: {}", user_id.bright_green());
        } else {
            println!(
                "No thread found for user: {}, starting new thread",
                user_id.bright_green()
            );
            let user = find_spotify_user(&pool, &user_id).await?;
            if let Some(user) = user {
                let email = user.0.clone();
                let token = user.1.clone();
                let did = user.2.clone();
                let stop_flag = Arc::new(AtomicBool::new(false));
                let cache = cache.clone();
                let nc = nc.clone();

                thread_map.insert(email.clone(), Arc::clone(&stop_flag));

                thread::spawn(move || {
                    let rt = tokio::runtime::Runtime::new().unwrap();
                    match rt.block_on(async {
                        watch_currently_playing(
                            email.clone(),
                            token,
                            did,
                            stop_flag,
                            cache.clone(),
                        )
                        .await?;
                        Ok::<(), Error>(())
                    }) {
                        Ok(_) => {}
                        Err(e) => {
                            println!(
                                "{} Error starting thread for user: {} - {}",
                                format!("[{}]", email).bright_green(),
                                email.bright_green(),
                                e.to_string().bright_red()
                            );
                            match rt
                                .block_on(nc.publish("rocksky.spotify.user", email.clone().into()))
                            {
                                Ok(_) => {}
                                Err(e) => {
                                    println!(
                                        "{} Error publishing message to restart thread: {}",
                                        format!("[{}]", email).bright_green(),
                                        e.to_string().bright_red()
                                    );
                                }
                            }
                        }
                    }
                });
            }
        }
    }

    Ok(())
}

pub async fn refresh_token(token: &str) -> Result<AccessToken, Error> {
    if env::var("SPOTIFY_CLIENT_ID").is_err() || env::var("SPOTIFY_CLIENT_SECRET").is_err() {
        panic!("Please set SPOTIFY_CLIENT_ID and SPOTIFY_CLIENT_SECRET environment variables");
    }

    let client_id = env::var("SPOTIFY_CLIENT_ID")?;
    let client_secret = env::var("SPOTIFY_CLIENT_SECRET")?;

    let client = Client::new();
    let response = client
        .post("https://accounts.spotify.com/api/token")
        .basic_auth(&client_id, Some(client_secret))
        .form(&[
            ("grant_type", "refresh_token"),
            ("refresh_token", token),
            ("client_id", &client_id),
        ])
        .send()
        .await?;

    let token = response.json::<AccessToken>().await?;
    Ok(token)
}

pub async fn get_currently_playing(
    cache: Cache,
    user_id: &str,
    token: &str,
) -> Result<Option<(CurrentlyPlaying, bool)>, Error> {
    // Check if we have cached data
    if let Ok(Some(data)) = cache.get(user_id) {
        println!(
            "{} {}",
            format!("[{}]", user_id).bright_green(),
            "Using cache".cyan()
        );
        if data == "No content" {
            return Ok(None);
        }

        let decoded_data = serde_json::from_str::<CurrentlyPlaying>(&data);
        if decoded_data.is_err() {
            println!(
                "{} {} {}",
                format!("[{}]", user_id).bright_green(),
                "Cache is invalid".red(),
                data
            );
            cache.setex(user_id, "No content", 10)?;
            cache.del(&format!("{}:current", user_id))?;
            cache.del(&format!("{}:track_state", user_id))?;
            return Ok(None);
        }

        let data: CurrentlyPlaying = decoded_data.unwrap();

        let changed = detect_track_change(&cache, user_id, &data)?;
        return Ok(Some((data, changed)));
    }

    let token = refresh_token(token).await?;
    let client = Client::new();
    let response = client
        .get(format!("{}/me/player/currently-playing", BASE_URL))
        .bearer_auth(token.access_token)
        .send()
        .await?;

    let headers = response.headers().clone();
    let status = response.status().as_u16();
    let data = response.text().await?;

    if status == 429 {
        println!(
            "{} Too many requests, retry-after {}",
            format!("[{}]", user_id).bright_green(),
            headers
                .get("retry-after")
                .unwrap()
                .to_str()
                .unwrap()
                .bright_green()
        );
        return Ok(None);
    }

    if status == 204 {
        println!("No content");
        // Clear track state when nothing is playing
        cache.del(&format!("{}:track_state", user_id))?;

        let ttl = if cache.get(&format!("{}:previous", user_id))?.is_none() {
            30
        } else {
            10
        };

        cache.setex(user_id, "No content", ttl)?;
        cache.del(&format!("{}:current", user_id))?;
        return Ok(None);
    }

    if serde_json::from_str::<CurrentlyPlaying>(&data).is_err() {
        println!(
            "{} {} {}",
            format!("[{}]", user_id).bright_green(),
            "Invalid data received".red(),
            data
        );
        cache.setex(user_id, "No content", 10)?;
        cache.del(&format!("{}:current", user_id))?;
        cache.del(&format!("{}:track_state", user_id))?;
        return Ok(None);
    }

    let currently_playing_data = serde_json::from_str::<CurrentlyPlaying>(&data)?;

    let ttl = if cache.get(&format!("{}:previous", user_id))?.is_none() {
        30
    } else {
        15
    };

    cache.setex(
        user_id,
        &serde_json::to_string(&currently_playing_data)?,
        ttl,
    )?;
    cache.del(&format!("{}:current", user_id))?;

    // Detect track change and update track state
    let changed = detect_track_change(&cache, user_id, &currently_playing_data)?;

    // Update previous song cache
    cache.setex(
        &format!("{}:previous", user_id),
        &serde_json::to_string(&currently_playing_data)?,
        600,
    )?;

    Ok(Some((currently_playing_data, changed)))
}

fn detect_track_change(
    cache: &Cache,
    user_id: &str,
    current: &CurrentlyPlaying,
) -> Result<bool, Error> {
    let track_state_key = format!("{}:track_state", user_id);

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();

    let current_item = match &current.item {
        Some(item) => item,
        None => {
            let _ = cache.del(&track_state_key);
            return Ok(false);
        }
    };

    let previous_state = cache.get(&track_state_key)?;

    let changed = match previous_state {
        Some(state_str) => {
            if let Ok(prev_state) = serde_json::from_str::<TrackState>(&state_str) {
                if prev_state.track_id != current_item.id {
                    true
                } else {
                    // Same track - check if we should scrobble based on progress and time
                    let progress_diff =
                        current.progress_ms.unwrap_or(0) as i64 - prev_state.progress_ms as i64;
                    let time_diff = now - prev_state.last_updated;

                    // Only consider it changed if:
                    // 1. We haven't scrobbled this track yet
                    // 2. Significant progress was made (more than 10 seconds or reasonable time passed)
                    // 3. Track is actually playing
                    !prev_state.scrobbled
                        && current.is_playing
                        && (progress_diff > 10000 || (time_diff > 30 && progress_diff > 0))
                }
            } else {
                // Invalid previous state, treat as changed
                true
            }
        }
        None => {
            // No previous state, treat as new track
            current.is_playing
        }
    };

    let new_state = TrackState {
        track_id: current_item.id.clone(),
        progress_ms: current.progress_ms.unwrap_or(0),
        scrobbled: changed, // Mark as scrobbled if we're reporting a change
        last_updated: now,
    };

    cache.setex(&track_state_key, &serde_json::to_string(&new_state)?, 300)?;

    Ok(changed)
}

pub async fn get_artist(
    cache: Cache,
    artist_id: &str,
    token: &str,
) -> Result<Option<Artist>, Error> {
    if let Ok(Some(data)) = cache.get(artist_id) {
        return Ok(Some(serde_json::from_str(&data)?));
    }

    let token = refresh_token(token).await?;
    let client = Client::new();
    let response = client
        .get(&format!("{}/artists/{}", BASE_URL, artist_id))
        .bearer_auth(token.access_token)
        .send()
        .await?;

    let headers = response.headers().clone();
    let data = response.text().await?;

    if data == "Too many requests" {
        println!(
            "> retry-after {}",
            headers.get("retry-after").unwrap().to_str().unwrap()
        );
        println!("> {} [get_artist]", data);
        return Ok(None);
    }

    cache.setex(artist_id, &data, 20)?;
    Ok(Some(serde_json::from_str(&data)?))
}

pub async fn get_album(cache: Cache, album_id: &str, token: &str) -> Result<Option<Album>, Error> {
    if let Ok(Some(data)) = cache.get(album_id) {
        return Ok(Some(serde_json::from_str(&data)?));
    }

    let token = refresh_token(token).await?;
    let client = Client::new();
    let response = client
        .get(&format!("{}/albums/{}", BASE_URL, album_id))
        .bearer_auth(token.access_token)
        .send()
        .await?;

    let headers = response.headers().clone();
    let data = response.text().await?;

    if data == "Too many requests" {
        println!(
            "> retry-after {}",
            headers.get("retry-after").unwrap().to_str().unwrap()
        );
        println!("> {} [get_album]", data);
        return Ok(None);
    }

    cache.setex(album_id, &data, 20)?;
    Ok(Some(serde_json::from_str(&data)?))
}

pub async fn get_album_tracks(
    cache: Cache,
    album_id: &str,
    token: &str,
) -> Result<AlbumTracks, Error> {
    if let Ok(Some(data)) = cache.get(&format!("{}:tracks", album_id)) {
        return Ok(serde_json::from_str(&data)?);
    }

    let token = refresh_token(token).await?;
    let client = Client::new();
    let mut all_tracks = Vec::new();
    let mut offset = 0;
    let limit = 50;

    loop {
        let response = client
            .get(&format!("{}/albums/{}/tracks", BASE_URL, album_id))
            .bearer_auth(&token.access_token)
            .query(&[
                ("limit", &limit.to_string()),
                ("offset", &offset.to_string()),
            ])
            .send()
            .await?;

        let headers = response.headers().clone();
        let data = response.text().await?;

        if data == "Too many requests" {
            println!(
                "> retry-after {}",
                headers.get("retry-after").unwrap().to_str().unwrap()
            );
            println!("> {} [get_album_tracks]", data);
            continue;
        }

        let album_tracks: AlbumTracks = serde_json::from_str(&data)?;
        if album_tracks.items.is_empty() {
            break;
        }

        all_tracks.extend(album_tracks.items);
        offset += limit;
    }

    let all_tracks_json = serde_json::to_string(&all_tracks)?;
    cache.setex(&format!("{}:tracks", album_id), &all_tracks_json, 20)?;

    Ok(AlbumTracks {
        items: all_tracks,
        ..Default::default()
    })
}

pub async fn find_spotify_users(
    pool: &Pool<Postgres>,
    offset: usize,
    limit: usize,
) -> Result<Vec<(String, String, String, String)>, Error> {
    let results: Vec<SpotifyTokenWithEmail> = sqlx::query_as(
        r#"
        SELECT * FROM spotify_tokens
        LEFT JOIN spotify_accounts ON spotify_tokens.user_id = spotify_accounts.user_id
        LEFT JOIN users ON spotify_accounts.user_id = users.xata_id
        LIMIT $1 OFFSET $2
        "#,
    )
    .bind(limit as i64)
    .bind(offset as i64)
    .fetch_all(pool)
    .await?;

    let mut user_tokens = vec![];
    for result in &results {
        let token = decrypt_aes_256_ctr(
            &result.refresh_token,
            &hex::decode(env::var("SPOTIFY_ENCRYPTION_KEY")?)?,
        )?;
        user_tokens.push((
            result.email.clone(),
            token,
            result.did.clone(),
            result.user_id.clone(),
        ));
    }

    Ok(user_tokens)
}

pub async fn find_spotify_user(
    pool: &Pool<Postgres>,
    email: &str,
) -> Result<Option<(String, String, String)>, Error> {
    let result: Vec<SpotifyTokenWithEmail> = sqlx::query_as(
        r#"
        SELECT * FROM spotify_tokens
        LEFT JOIN spotify_accounts ON spotify_tokens.user_id = spotify_accounts.user_id
        LEFT JOIN users ON spotify_accounts.user_id = users.xata_id
        WHERE spotify_accounts.email = $1
        "#,
    )
    .bind(email)
    .fetch_all(pool)
    .await?;

    match result.first() {
        Some(result) => {
            let token = decrypt_aes_256_ctr(
                &result.refresh_token,
                &hex::decode(env::var("SPOTIFY_ENCRYPTION_KEY")?)?,
            )?;
            Ok(Some((result.email.clone(), token, result.did.clone())))
        }
        None => Ok(None),
    }
}

pub async fn watch_currently_playing(
    spotify_email: String,
    token: String,
    did: String,
    stop_flag: Arc<AtomicBool>,
    cache: Cache,
) -> Result<(), Error> {
    println!(
        "{} {}",
        format!("[{}]", spotify_email).bright_green(),
        "Checking currently playing".cyan()
    );

    // Remove the separate progress tracking thread - it was causing race conditions
    // and unnecessary complexity

    loop {
        if stop_flag.load(std::sync::atomic::Ordering::Relaxed) {
            println!(
                "{} Stopping Thread",
                format!("[{}]", spotify_email).bright_green()
            );
            break;
        }

        let spotify_email = spotify_email.clone();
        let token = token.clone();
        let did = did.clone();
        let cache = cache.clone();

        let currently_playing = get_currently_playing(cache.clone(), &spotify_email, &token).await;
        let currently_playing = match currently_playing {
            Ok(currently_playing) => currently_playing,
            Err(e) => {
                println!(
                    "{} {}",
                    format!("[{}]", spotify_email).bright_green(),
                    e.to_string().bright_red()
                );
                tokio::time::sleep(tokio::time::Duration::from_millis(2000)).await;
                continue;
            }
        };

        if let Some((data, changed)) = currently_playing {
            if data.item.is_none() {
                println!(
                    "{} {}",
                    format!("[{}]", spotify_email).bright_green(),
                    "No song playing".yellow()
                );
                tokio::time::sleep(tokio::time::Duration::from_millis(2000)).await;
                continue;
            }

            let data_item = data.item.unwrap();
            println!(
                "{} {} is_playing: {} changed: {}",
                format!("[{}]", spotify_email).bright_green(),
                format!("{} - {}", data_item.name, data_item.artists[0].name).yellow(),
                data.is_playing,
                changed
            );

            // Only scrobble if there's a genuine track change and the track is playing
            if changed && data.is_playing {
                // Add a small delay to prevent rapid duplicate scrobbles
                tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

                match scrobble(cache.clone(), &spotify_email, &did, &token).await {
                    Ok(_) => {
                        println!(
                            "{} {}",
                            format!("[{}]", spotify_email).bright_green(),
                            "Scrobbled successfully".green()
                        );
                    }
                    Err(e) => {
                        println!(
                            "{} Scrobble failed: {}",
                            format!("[{}]", spotify_email).bright_green(),
                            e.to_string().bright_red()
                        );
                    }
                }

                // Spawn background task for library updates
                let cache_clone = cache.clone();
                let token_clone = token.clone();
                let spotify_email_clone = spotify_email.clone();
                let did_clone = did.clone();
                let album_id = data_item.album.id.clone();

                thread::spawn(move || {
                    let rt = tokio::runtime::Runtime::new().unwrap();
                    match rt.block_on(async {
                        get_album_tracks(cache_clone.clone(), &album_id, &token_clone).await?;
                        get_album(cache_clone.clone(), &album_id, &token_clone).await?;
                        update_library(
                            cache_clone.clone(),
                            &spotify_email_clone,
                            &did_clone,
                            &token_clone,
                        )
                        .await?;
                        Ok::<(), Error>(())
                    }) {
                        Ok(_) => {
                            println!(
                                "{} Library updated successfully",
                                format!("[{}]", spotify_email_clone).bright_green()
                            );
                        }
                        Err(e) => {
                            println!(
                                "{} Library update failed: {}",
                                format!("[{}]", spotify_email_clone).bright_green(),
                                e.to_string().bright_red()
                            );
                        }
                    }
                });
            }
        }

        tokio::time::sleep(tokio::time::Duration::from_millis(2000)).await;
    }

    Ok(())
}
