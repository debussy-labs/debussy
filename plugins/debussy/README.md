# Debussy plugin

The skill `pipelines` for Claude Code: it takes you from a source database to a [Debussy](https://github.com/debussy-labs/debussy) pipeline that runs on your machine, with the `debussy` command.

```
/plugin marketplace add debussy-labs/debussy
/plugin install debussy@debussy-labs
```

Then ask for what you need ("ingest the orders table of my MySQL database into DuckDB", "create a shop database with a year of orders", or "how much do we sell per day?"), or call `/debussy:pipelines`.

[The documentation](https://github.com/debussy-labs/debussy/blob/main/docs/agent-skill.md) says what it does, what it asks and how it treats credentials.
