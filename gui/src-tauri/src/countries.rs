//! Which country a peer's address is in, for the flag the peer table can show beside it.
//!
//! This is the window's business and not the library's: nothing about a download depends on
//! it. It's off unless the user turns it on, and only then is anything fetched: DB-IP's free
//! country database (<https://db-ip.com>, CC BY 4.0), a few megabytes, published monthly and
//! kept in the cache directory. Addresses are looked up in that file, on this machine; no
//! peer's address is sent anywhere.

use flate2::read::GzDecoder;
use maxminddb::{Reader, geoip2};
use serde::Serialize;
use std::io::Read;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::RwLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tauri::State;

const FILE_NAME: &str = "dbip-country-lite.mmdb";
/// A new database comes out at the start of each month; one older than this has a successor.
const STALE_AFTER: Duration = Duration::from_secs(32 * 24 * 60 * 60);
/// The file is about 4 MB compressed and 8 MB not; anything far past that isn't it.
const MAX_COMPRESSED: usize = 64 << 20;
const MAX_DATABASE: u64 = 256 << 20;

pub struct Countries {
    path: PathBuf,
    database: RwLock<Option<Reader<Vec<u8>>>>,
    /// one download at a time, however many times the page asks
    loading: tokio::sync::Mutex<()>,
}

/// The database in use, as the settings describe it.
#[derive(Serialize)]
pub struct Loaded {
    /// when DB-IP built it, in seconds since the epoch
    built: u64,
}

impl Countries {
    pub fn new(cache_dir: PathBuf) -> Self {
        Countries {
            path: cache_dir.join(FILE_NAME),
            database: RwLock::new(None),
            loading: tokio::sync::Mutex::new(()),
        }
    }

    fn built(&self) -> Option<u64> {
        self.database
            .read()
            .unwrap()
            .as_ref()
            .map(|db| db.metadata().build_epoch)
    }

    fn country(&self, addr: &str) -> Option<String> {
        let ip = ip_of(addr)?;
        let database = self.database.read().unwrap();
        let found: geoip2::Country = database.as_ref()?.lookup(ip).ok()?.decode().ok()??;
        found.country.iso_code.map(str::to_ascii_lowercase)
    }
}

/// The address a peer is shown by (`1.2.3.4:6881`, `[2001:db8::1]:6881`), as the address to
/// look up: an IPv4 one that arrived over an IPv6 socket is still that IPv4 one.
fn ip_of(addr: &str) -> Option<IpAddr> {
    Some(addr.parse::<SocketAddr>().ok()?.ip().to_canonical())
}

fn age(built: u64) -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH + Duration::from_secs(built))
        .unwrap_or_default()
}

/// The year and month `months_back` months before the one `now` (seconds since the epoch)
/// falls in, by the calendar in UTC.
fn month(now: u64, months_back: u32) -> (i64, u32) {
    // Howard Hinnant's days-to-civil, kept to the year and month
    let days = (now / 86_400) as i64 + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era = (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    let months = year * 12 + (month - 1) - i64::from(months_back);
    (months.div_euclid(12), months.rem_euclid(12) as u32 + 1)
}

fn url((year, month): (i64, u32)) -> String {
    format!("https://download.db-ip.com/free/dbip-country-lite-{year}-{month:02}.mmdb.gz")
}

/// Fetches the newest database there is: this month's, or last month's in the first hours of
/// a month, before the new one is out.
async fn download() -> Result<Vec<u8>, String> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .build()
        .map_err(|e| e.to_string())?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let mut last = String::new();
    for months_back in 0..2 {
        let url = url(month(now, months_back));
        match fetch(&client, &url).await {
            Ok(database) => return Ok(database),
            Err(e) => last = format!("{url}: {e}"),
        }
    }
    Err(last)
}

async fn fetch(client: &reqwest::Client, url: &str) -> Result<Vec<u8>, String> {
    let mut response = client
        .get(url)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|e| e.to_string())?;
    let mut compressed = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|e| e.to_string())? {
        if compressed.len() + chunk.len() > MAX_COMPRESSED {
            return Err("far larger than a country database is".into());
        }
        compressed.extend_from_slice(&chunk);
    }
    let mut database = Vec::new();
    GzDecoder::new(compressed.as_slice())
        .take(MAX_DATABASE)
        .read_to_end(&mut database)
        .map_err(|e| format!("not the gzip file it should be: {e}"))?;
    Ok(database)
}

/// Makes the database ready, fetching it if there's none here or the one here has a
/// successor. Called when the feature is on, at startup and when it's switched on; the page
/// shows that it's waiting while this runs. A database that's merely old is still used when
/// a newer one can't be had.
#[tauri::command]
pub async fn countries_load(countries: State<'_, Countries>) -> Result<Loaded, String> {
    let _one_at_a_time = countries.loading.lock().await;
    if countries.built().is_none()
        && let Ok(bytes) = tokio::fs::read(&countries.path).await
        && let Ok(database) = Reader::from_source(bytes)
    {
        *countries.database.write().unwrap() = Some(database);
    }
    if let Some(built) = countries.built()
        && age(built) < STALE_AFTER
    {
        return Ok(Loaded { built });
    }
    let fetched = async {
        let bytes = download().await?;
        let database = Reader::from_source(bytes.clone()).map_err(|e| format!("not a database: {e}"))?;
        // written beside its place and moved in, so a half-written file is never the one read
        let partial = countries.path.with_extension("mmdb.part");
        if let Some(dir) = countries.path.parent() {
            tokio::fs::create_dir_all(dir).await.map_err(|e| e.to_string())?;
        }
        tokio::fs::write(&partial, &bytes).await.map_err(|e| e.to_string())?;
        tokio::fs::rename(&partial, &countries.path)
            .await
            .map_err(|e| e.to_string())?;
        Ok::<_, String>(database)
    }
    .await;
    match fetched {
        Ok(database) => *countries.database.write().unwrap() = Some(database),
        Err(e) => {
            tracing::warn!("country database: {e}");
            if countries.built().is_none() {
                return Err(e);
            }
        }
    }
    Ok(Loaded {
        built: countries
            .built()
            .expect("a database was just put there or was there already"),
    })
}

/// The countries of `addrs`, each as a lower-case ISO 3166-1 code, or nothing where the
/// database has none (a private address, say) or isn't loaded.
#[tauri::command(async)]
pub fn countries_of(countries: State<Countries>, addrs: Vec<String>) -> Vec<Option<String>> {
    addrs.iter().map(|addr| countries.country(addr)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_the_months_a_database_is_published_under() {
        // 2026-11-28
        let now = 1_795_824_000;
        assert_eq!(month(now, 0), (2026, 11));
        assert_eq!(month(now, 1), (2026, 10));
        // back across a year's start, from 2027-01-01 00:00:00
        let new_year = 1_798_761_600;
        assert_eq!(month(new_year, 0), (2027, 1));
        assert_eq!(month(new_year, 1), (2026, 12));
        // the last second of a leap day
        assert_eq!(month(1_709_251_199, 0), (2024, 2));
        assert_eq!(
            url((2026, 3)),
            "https://download.db-ip.com/free/dbip-country-lite-2026-03.mmdb.gz"
        );
    }

    #[test]
    fn takes_the_address_out_of_how_a_peer_is_shown() {
        assert_eq!(ip_of("8.8.8.8:6881"), Some("8.8.8.8".parse().unwrap()));
        assert_eq!(ip_of("[2001:db8::1]:51413"), Some("2001:db8::1".parse().unwrap()));
        assert_eq!(ip_of("[::ffff:8.8.8.8]:6881"), Some("8.8.8.8".parse().unwrap()));
        assert_eq!(ip_of("DHT"), None);
    }

    /// Against the real thing, over the network: `cargo test -- --ignored countries`.
    #[tokio::test]
    #[ignore]
    async fn finds_well_known_addresses_in_the_published_database() {
        let countries = Countries::new(std::env::temp_dir());
        *countries.database.write().unwrap() = Some(Reader::from_source(download().await.unwrap()).unwrap());
        assert!(age(countries.built().unwrap()) < STALE_AFTER * 2);
        // a university's and a registry's, which stay where they are; an anycast address
        // (a public resolver's, say) is wherever the database's makers last saw it
        assert_eq!(countries.country("128.32.0.1:6881").as_deref(), Some("us"));
        assert_eq!(countries.country("193.0.6.139:6881").as_deref(), Some("nl"));
        assert_eq!(
            countries.country("[2001:67c:2e8:22::c100:68b]:6881").as_deref(),
            Some("nl")
        );
        assert_eq!(countries.country("[::ffff:193.0.6.139]:1").as_deref(), Some("nl"));
        assert_eq!(countries.country("192.168.1.10:6881"), None);
    }
}
