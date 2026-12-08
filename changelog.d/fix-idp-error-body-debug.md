### Security

- Identity-provider error bodies no longer reach warn-level logs (#202)

    When an IdP, token-exchange or Polaris token endpoint rejected a request, the response body (which can echo the username, client id or internal hints) was logged at `warn`. The `warn` line now carries the HTTP status only; the body is logged on a separate `debug` line. Clients already received a generic message.
