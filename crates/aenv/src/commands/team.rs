use crate::client::{
    teams::{ApiKey, Team, TeamLimits},
    Client,
};
use crate::output::{self, Format};
use anyhow::Result;
use clap::{Args as ClapArgs, Subcommand};
use tabled::Tabled;

/// Team management; requires the deployment's admin API key.
#[derive(ClapArgs)]
pub struct TeamArgs {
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
    },
    /// List teams.
    #[command(visible_alias = "ls")]
    List {
        #[arg(long, value_enum)]
        output: Option<Format>,
    },
    /// Inspect a team by ID.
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
    /// Show a team's per-sandbox limits, or replace them when any limit is given.
    Limits {
        team: String,
        #[arg(long = "max-vcpu")]
        max_vcpu: Option<u64>,
        #[arg(long = "max-ram-mb")]
        max_ram_mb: Option<u64>,
        #[arg(long = "max-length-hours")]
        max_length_hours: Option<u64>,
    },
}

/// Team API key management; requires the deployment's admin API key.
#[derive(ClapArgs)]
pub struct ApiKeyArgs {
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

pub fn run_team(args: TeamArgs) -> Result<()> {
    let client = Client::from_env()?;
    match args.cmd {
        TeamSub::Create { slug, name } => {
            let team = client.create_team(&slug, name.as_deref().unwrap_or(&slug))?;
            println!("Created team {} ({})", team.slug, team.team_id);
            Ok(())
        }
        TeamSub::List { output } => {
            let teams = client.list_teams()?;
            output::render(output::resolve(output), &teams, |team: &Team| TeamRow {
                team_id: team.team_id.clone(),
                slug: team.slug.clone(),
                name: team.name.clone(),
                admin: team.is_admin.to_string(),
                banned: team.is_banned.to_string(),
            })
        }
        TeamSub::Inspect { team } => print_json(&client.get_team(&team)?),
        TeamSub::Ban { team, reason } => {
            print_json(&client.set_team_banned(&team, true, reason.as_deref())?)
        }
        TeamSub::Unban { team } => print_json(&client.set_team_banned(&team, false, None)?),
        TeamSub::Promote { team } => print_json(&client.set_team_admin(&team, true)?),
        TeamSub::Demote { team } => print_json(&client.set_team_admin(&team, false)?),
        TeamSub::Limits {
            team,
            max_vcpu,
            max_ram_mb,
            max_length_hours,
        } => {
            if max_vcpu.is_none() && max_ram_mb.is_none() && max_length_hours.is_none() {
                return print_json(&client.get_team_limits(&team)?);
            }
            print_json(&client.put_team_limits(
                &team,
                &TeamLimits {
                    max_vcpu,
                    max_ram_mb,
                    max_length_hours,
                },
            )?)
        }
    }
}

pub fn run_api_key(args: ApiKeyArgs) -> Result<()> {
    let client = Client::from_env()?;
    match args.cmd {
        ApiKeySub::Create { team, name } => {
            let key = client.create_api_key(&team, &name)?;
            println!("Created API key {} ({})", key.name, key.id);
            if let Some(raw) = key.key {
                println!("{raw}");
                eprintln!("Store this key now; it cannot be shown again.");
            }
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
    team_id: String,
    slug: String,
    name: String,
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
    use clap::Parser;

    #[test]
    fn team_and_api_key_commands_parse() {
        for args in [
            &["aenv", "team", "create", "alpha", "--name", "Alpha"][..],
            &["aenv", "team", "ls"],
            &["aenv", "team", "ban", "t1", "--reason", "billing"],
            &["aenv", "team", "unban", "t1"],
            &["aenv", "team", "promote", "t1"],
            &["aenv", "team", "demote", "t1"],
            &[
                "aenv",
                "team",
                "limits",
                "t1",
                "--max-vcpu",
                "2",
                "--max-length-hours",
                "1",
            ],
            &["aenv", "api-key", "create", "t1", "ci"],
            &["aenv", "api-key", "ls", "t1"],
            &["aenv", "api-key", "delete", "t1", "k1"],
        ] {
            if let Err(error) = crate::Cli::try_parse_from(args) {
                panic!("{args:?}: {error}");
            }
        }
        assert!(crate::Cli::try_parse_from(["aenv", "api-key", "create", "t1"]).is_err());
    }
}
