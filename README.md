# injected.py — Injected IRC for WeeChat

A WeeChat Python script that connects to your [Injected](https://injected-irc.com) account through its
[HTTP API](https://injected-irc.com/developers.html). Your IRC connections stay on Injected, and WeeChat
becomes another client for them, with buffers, nicklists, history, highlights and read markers.

## Requirements

- WeeChat ≥ 4.1 (needs `hook_url`)
- `python3` on `PATH`. The live event stream runs in a small helper process that uses only the standard library.

## Install

```sh
cp injected.py ~/.local/share/weechat/python/
ln -s ../injected.py ~/.local/share/weechat/python/autoload/   # optional: load on start
```

1. In Injected, go to **user menu → Account settings → API tokens** and create a token with scopes
   `read` and `send`. Add `manage` only if you want `/injected net connect|disconnect|reconnect`.
2. In WeeChat:

```
/secure set injected_token inj_pat_xxxxxxxx
/set plugins.var.python.injected.token "${sec.data.injected_token}"
/python load injected.py
```

The script connects automatically when it loads. You can also run `/injected connect`.

## Usage

- Each network gets a server buffer (`python.server.<net>`). Each channel or query gets its own buffer
  (`python.<net>.<target>`).
- Text you type in a channel or query buffer is sent with `POST /messages`.
- These commands are handled in Injected buffers: `/me /msg /notice /query /join /part /topic /nick /away
  /quote /whois /mode /kick /invite /who /names /list /ctcp`.
- `/injected connect|disconnect|reconnect|status|list|history [n]|attach|detach [net]|net connect|disconnect|reconnect [net]`
- By default WeeChat attaches to every network on your account. To pick which ones it shows, use
  `/injected detach <network>` and `/injected attach <network>`, or set the list yourself:
  ```
  /set plugins.var.python.injected.networks "libera,oftc"   # only these
  /set plugins.var.python.injected.networks "*,!efnet"      # everything but efnet
  ```
  Names, ids and wildcards work. A detached network gets no buffers here, but it stays connected on
  Injected and other clients still see it. `/injected list` shows which networks are attached.
- Manage the networks on your account with `/injected net` (needs the `manage` scope):
  ```
  /injected net add libera irc.libera.chat/6697 -nick=me -autojoin=#weechat,#libera
  /injected net set libera -sasl_username=me -sasl_password=${sec.data.libera}
  /injected net set libera realname My Real Name
  /injected net show libera
  /injected net del libera -yes
  ```
  Passwords are evaluated, so `${sec.data...}` keeps them out of your command history. Changing host, port
  or TLS makes Injected forget the stored password, SASL login and connect commands unless you set them
  again in the same command. See `/help injected` for every setting.
- Closing a channel buffer only closes it locally. Use `/part` to leave the channel.
- `/injected disconnect` detaches WeeChat. It stops the event stream and closes the Injected buffers, but
  your IRC connections stay up on Injected. `/injected reconnect` keeps the buffers open and fills in what
  you missed. To take a network off IRC, use `/injected net disconnect <network>`.
- Replies to `/quote` and `/mode` only show up when Injected has an event for them (whois, names,
  errors and so on).

## Options (`/fset plugins.var.python.injected`)

| option          | default                            | meaning                                                     |
|-----------------|------------------------------------|-------------------------------------------------------------|
| `token`         | `""`                               | API token (evaluated, so `${sec.data...}` works)            |
| `base_url`      | `https://injected-irc.com/api/v1`  | API base                                                    |
| `python`        | `python3`                          | interpreter for the event-stream helper                    |
| `autoconnect`   | `on`                               | connect on load                                             |
| `history_lines` | `50`                               | backlog lines fetched per buffer (0–500)                    |
| `mark_read`     | `on`                               | move Injected's read marker when you switch to a buffer     |
| `sync_read`     | `on`                               | drop a buffer from the hotlist when it is read elsewhere    |
| `show_joins`    | `on`                               | show join/part/quit                                         |
| `networks`      | `*`                                | networks to attach to (`libera,oftc`, `*,!efnet`; empty: none) |

## How it works

- REST calls use `weechat.hook_url`, so they never block.
- `GET /events` (SSE) runs in a child process (`hook_process_hashtable`). The token goes to it on stdin, so
  it never appears in `ps`. If the stream drops, the script reconnects with exponential backoff (up to 60s)
  and fills the gap from history. It stops after a 401.
- Backlog lines are tagged `no_log` and `notify_none`, so they don't fill your logs or the hotlist again.
  Lines from the gap after a reconnect are logged and notify as usual.
- Injected limits a message to 400 bytes, so longer input is split.
- Injected allows 120 requests a minute per token. The script queues requests and stays under 100 a
  minute, so there's always room to reopen the event stream. Logging in and anything you type go ahead
  of bulk history and nicklist loads. If it still gets a 429, it waits for `Retry-After` and retries.

## License

GPL-3.0-or-later, the same license as WeeChat. See [LICENSE](LICENSE).
