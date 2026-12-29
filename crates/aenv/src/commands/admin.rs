use crate::client::{
    teams::{AdminTeamListItem, ApiKey, TeamLimitsPatch},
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
    /// List teams (`GET /unstable/admin/teams`).
    #[command(visible_alias = "ls")]
    List {
        #[arg(long, value_enum)]
        output: Option<Format>,
    },
    /// Inspect a team by ID (`GET /unstable/admin/teams/{teamID}`).
    Inspect { team: String },
    /// Change the display name or contact email without changing the slug.
    Update {
        team: String,
        #[arg(long, required_unless_present = "email")]
        name: Option<String>,
        /// Set to an empty string to remove the email.
        #[arg(long, required_unless_present = "name")]
        email: Option<String>,
    },
    /// Make a team an admin team; its API keys get the admin key's rights.
    Promote { team: String },
    /// Make an admin team an ordinary team again.
    Demote { team: String },
    /// Show a team's per-sandbox limits, or set the limits that are given and keep the others.
    Limits {
        team: String,
        #[arg(long = "max-vcpu")]
        max_vcpu: Option<u64>,
        #[arg(long = "max-ram-mb")]
        max_ram_mb: Option<u64>,
        #[arg(long = "max-length-hours")]
        max_length_hours: Option<u64>,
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
        TeamSub::Update { team, name, email } => {
            print_json(&client.update_team(&team, name.as_deref(), email.as_deref())?)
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
            let patch = if clear {
                TeamLimitsPatch {
                    max_vcpu: Some(0),
                    max_ram_mb: Some(0),
                    max_length_hours: Some(0),
                }
            } else {
                TeamLimitsPatch {
                    max_vcpu,
                    max_ram_mb,
                    max_length_hours,
                }
            };
            if patch == TeamLimitsPatch::default() {
                print_json(&client.get_team_limits(&team)?)
            } else {
                print_json(&client.update_team_limits(&team, &patch)?)
            }
        }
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
            &["team", "update", "2", "--name", "Alpha 2"],
            &["team", "update", "2", "--email", ""],
            &[
                "team",
                "update",
                "2",
                "--name",
                "Alpha 2",
                "--email",
                "a@example.com",
            ],
            &["team", "limits", "2"],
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
        let update = ["aenv", "admin", "team", "update", "2"];
        assert!(crate::Cli::try_parse_from(update).is_err());
        let clear_and_set = "aenv admin team limits 2 --clear --max-vcpu 2".split(' ');
        assert!(crate::Cli::try_parse_from(clear_and_set).is_err());
        // Team management exists only under `admin`.
        assert!(crate::Cli::try_parse_from(["aenv", "team", "ls"]).is_err());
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
