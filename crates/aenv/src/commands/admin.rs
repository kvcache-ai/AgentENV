use crate::client::{
    teams::{AdminTeamListItem, ApiKey, TeamLimits, TeamLimitsResponse},
    Client,
};
use crate::output::{self, Format};
use anyhow::{Context, Result};
use clap::{Args as ClapArgs, Subcommand};
use tabled::Tabled;

/// Operator commands; they need the admin API key or a key of an admin team.
#[derive(ClapArgs)]
pub struct Args {
    #[command(subcommand)]
    cmd: Sub,
}

#[derive(Subcommand)]
enum Sub {
    /// Team management
    Team(TeamArgs),
    /// Team API key management
    #[command(name = "api-key")]
    ApiKey(ApiKeyArgs),
}

/// Team management; requires the deployment's admin API key.
#[derive(ClapArgs)]
struct TeamArgs {
    #[command(subcommand)]
    cmd: TeamSub,
}

#[derive(Subcommand)]
enum TeamSub {
    /// Create a team. The slug is permanent and namespaces the team's templates.
    Create {
        slug: String,
        /// Display name; defaults to the slug
        #[arg(long)]
        name: Option<String>,
        /// Contact email recorded on the team
        #[arg(long)]
        email: Option<String>,
    },
    /// List teams (`POST /unstable/admin/teams/query`).
    #[command(visible_alias = "ls")]
    List {
        #[arg(long, value_enum)]
        output: Option<Format>,
    },
    /// Inspect a team by ID (`GET /unstable/admin/teams/{teamID}`).
    Inspect { team: String },
    /// Ban a team; its API keys stop working within a minute.
    Ban {
        team: String,
        #[arg(long)]
        reason: Option<String>,
    },
    /// Lift a team's ban.
    Unban { team: String },
    /// Make a team an admin team; its API keys get the admin key's rights.
    Promote { team: String },
    /// Make an admin team an ordinary team again.
    Demote { team: String },
    /// Show a team's per-sandbox limits, or set the limits that are given and keep the others.
    Limits {
        team: String,
        #[arg(long = "max-vcpu")]
        max_vcpu: Option<i64>,
        #[arg(long = "max-ram-mb")]
        max_ram_mb: Option<i64>,
        #[arg(long = "max-length-hours")]
        max_length_hours: Option<i64>,
        /// Remove every limit
        #[arg(long, conflicts_with_all = ["max_vcpu", "max_ram_mb", "max_length_hours"])]
        clear: bool,
    },
}

/// Team API key management; requires the deployment's admin API key.
#[derive(ClapArgs)]
struct ApiKeyArgs {
    #[command(subcommand)]
    cmd: ApiKeySub,
}

#[derive(Subcommand)]
enum ApiKeySub {
    /// Create an API key for a team and print it once.
    Create { team: String, name: String },
    /// List a team's API keys.
    #[command(visible_alias = "ls")]
    List {
        team: String,
        #[arg(long, value_enum)]
        output: Option<Format>,
    },
    /// Revoke a team's API key.
    Delete { team: String, key_id: String },
}

fn print_json(value: &impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

pub fn run(args: Args) -> Result<()> {
    match args.cmd {
        Sub::Team(args) => run_team(args),
        Sub::ApiKey(args) => run_api_key(args),
    }
}

fn run_team(args: TeamArgs) -> Result<()> {
    let client = Client::from_env()?;
    match args.cmd {
        TeamSub::Create { slug, name, email } => {
            let team =
                client.create_team(&slug, name.as_deref().unwrap_or(&slug), email.as_deref())?;
            println!("Created team {} ({})", team.slug, team.team_id);
            Ok(())
        }
        TeamSub::List { output } => {
            let teams = client.list_teams()?;
            output::render(
                output::resolve(output),
                &teams,
                |team: &AdminTeamListItem| TeamRow {
                    id: team.id.clone(),
                    name: team.name.clone(),
                    email: if team.email.is_empty() {
                        "-".to_owned()
                    } else {
                        team.email.clone()
                    },
                    admin: team.is_admin.to_string(),
                    banned: team.is_banned.to_string(),
                },
            )
        }
        TeamSub::Inspect { team } => print_json(&client.get_team(&team)?),
        TeamSub::Ban { team, reason } => print_json(&client.ban_team(&team, reason.as_deref())?),
        TeamSub::Unban { team } => {
            client.unban_team(&team)?;
            println!("Unbanned team {team}");
            Ok(())
        }
        TeamSub::Promote { team } => print_json(&client.promote_team(&team)?),
        TeamSub::Demote { team } => {
            client.demote_team(&team)?;
            println!("Demoted team {team}");
            Ok(())
        }
        TeamSub::Limits {
            team,
            max_vcpu,
            max_ram_mb,
            max_length_hours,
            clear,
        } => {
            let next = if clear {
                TeamLimits::default()
            } else {
                let current = client.get_team_limits(&team)?;
                if max_vcpu.is_none() && max_ram_mb.is_none() && max_length_hours.is_none() {
                    return print_json(&current);
                }
                merge_limits(current.limits, max_vcpu, max_ram_mb, max_length_hours)
            };
            client.put_team_limits(&team, &next)?;
            print_json(&TeamLimitsResponse { limits: next })
        }
    }
}

/// The limits to store when only the given flags are set: the API replaces
/// every limit, so the others are sent back with their current value.
fn merge_limits(
    current: TeamLimits,
    max_vcpu: Option<i64>,
    max_ram_mb: Option<i64>,
    max_length_hours: Option<i64>,
) -> TeamLimits {
    TeamLimits {
        max_vcpu: max_vcpu.unwrap_or(current.max_vcpu),
        max_ram_mb: max_ram_mb.unwrap_or(current.max_ram_mb),
        max_length_hours: max_length_hours.unwrap_or(current.max_length_hours),
        ..current
    }
}

/// The raw key of a newly created API key, which no later response repeats.
fn created_key(key: &ApiKey) -> Result<&str> {
    let id = &key.id;
    key.key
        .as_deref()
        .filter(|raw| !raw.is_empty())
        .with_context(|| format!("API key {id} was created but not returned; delete it and retry"))
}

fn run_api_key(args: ApiKeyArgs) -> Result<()> {
    let client = Client::from_env()?;
    match args.cmd {
        ApiKeySub::Create { team, name } => {
            let key = client.create_api_key(&team, &name)?;
            let raw = created_key(&key)?;
            println!("Created API key {} ({})", key.name, key.id);
            println!("{raw}");
            eprintln!("Store this key now; it cannot be shown again.");
            Ok(())
        }
        ApiKeySub::List { team, output } => {
            let keys = client.list_api_keys(&team)?;
            output::render(output::resolve(output), &keys, |key: &ApiKey| KeyRow {
                id: key.id.clone(),
                name: key.name.clone(),
                key: format!(
                    "{}{}...{}",
                    key.mask.prefix, key.mask.masked_value_prefix, key.mask.masked_value_suffix
                ),
                last_used: key.last_used.clone().unwrap_or_else(|| "-".to_owned()),
            })
        }
        ApiKeySub::Delete { team, key_id } => {
            client.delete_api_key(&team, &key_id)?;
            println!("Deleted API key {key_id}");
            Ok(())
        }
    }
}

#[derive(Tabled)]
struct TeamRow {
    #[tabled(rename = "TEAM ID")]
    id: String,
    name: String,
    email: String,
    admin: String,
    banned: String,
}

#[derive(Tabled)]
struct KeyRow {
    #[tabled(rename = "KEY ID")]
    id: String,
    name: String,
    key: String,
    #[tabled(rename = "LAST USED")]
    last_used: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::teams::ApiKeyMask;
    use clap::Parser;

    #[test]
    fn team_and_api_key_commands_parse() {
        for args in [
            &[
                "team",
                "create",
                "alpha",
                "--name",
                "Alpha",
                "--email",
                "alpha@example.com",
            ][..],
            &["team", "ls"],
            &["team", "ban", "2", "--reason", "billing"],
            &["team", "unban", "2"],
            &["team", "promote", "2"],
            &["team", "demote", "2"],
            &[
                "team",
                "limits",
                "2",
                "--max-vcpu",
                "2",
                "--max-length-hours",
                "1",
            ],
            &["team", "limits", "2", "--clear"],
            &["api-key", "create", "2", "ci"],
            &["api-key", "ls", "2"],
            &["api-key", "delete", "2", "k1"],
        ] {
            let args = [&["aenv", "admin"][..], args].concat();
            if let Err(error) = crate::Cli::try_parse_from(&args) {
                panic!("{args:?}: {error}");
            }
        }
        let missing_name = ["aenv", "admin", "api-key", "create", "2"];
        assert!(crate::Cli::try_parse_from(missing_name).is_err());
        let update = ["aenv", "admin", "team", "update", "2", "--name", "Alpha 2"];
        assert!(crate::Cli::try_parse_from(update).is_err());
        let clear_and_set = "aenv admin team limits 2 --clear --max-vcpu 2".split(' ');
        assert!(crate::Cli::try_parse_from(clear_and_set).is_err());
        // Team management exists only under `admin`.
        assert!(crate::Cli::try_parse_from(["aenv", "team", "ls"]).is_err());
    }

    #[test]
    fn limits_that_are_not_given_keep_their_value() {
        let current = TeamLimits {
            max_vcpu: 8,
            max_ram_mb: 4096,
            ..Default::default()
        };
        let merged = merge_limits(current, Some(2), None, Some(1));
        assert_eq!(
            (merged.max_vcpu, merged.max_ram_mb, merged.max_length_hours),
            (2, 4096, 1)
        );
        assert_eq!(merged.concurrent_sandboxes, 0);
    }

    #[test]
    fn a_created_key_must_carry_its_raw_key() {
        let key = |raw: Option<&str>| ApiKey {
            id: "k1".into(),
            name: "ci".into(),
            mask: ApiKeyMask {
                prefix: "aenv_".into(),
                value_length: 40,
                masked_value_prefix: "ab".into(),
                masked_value_suffix: "cdef".into(),
            },
            last_used: None,
            key: raw.map(str::to_owned),
        };
        assert_eq!(
            created_key(&key(Some("aenv_abcdef"))).unwrap(),
            "aenv_abcdef"
        );
        // Only the create response carries the raw key, so its absence is an error.
        for missing in [None, Some("")] {
            let error = created_key(&key(missing)).unwrap_err();
            assert!(error.to_string().contains("k1"), "{error}");
        }
    }
}
