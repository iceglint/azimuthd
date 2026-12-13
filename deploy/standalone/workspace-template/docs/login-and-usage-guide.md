# Headless login

In the configured Slack work channel, send control commands as a new message
beginning with an exclamation mark. Only configured instance administrators
can manage shared server credentials.

- Send `!login` to check backend credential status.
- Send `!login codex`. Visit the official OpenAI device link and enter the device code.
- Send `!login agy`. Complete Google authorization and submit the returned code
  using `!login agy <code>` in the same conversation. Use a private work channel.
- Use `!login cancel` in the originating thread to stop waiting without replacing credentials.
- Send `!m list` to view model choices. Existing running turns are not restarted.

DSH needs a configured API key, not an OAuth device flow.
