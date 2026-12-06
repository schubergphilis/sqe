### Security

- Reviewed the accepted `paste` advisory (RUSTSEC-2024-0436) and set its next review to 2027-03-06

    `paste` is unmaintained and has no known vulnerability. The only dependency path left is `datafusion-functions-json`, whose 0.56.0 release still uses it; the upstream change that removes it is open. The `deny.toml` note now names that path instead of the crates that no longer pull `paste`.
