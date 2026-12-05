# injected.py - use your Injected IRC (https://injected-irc.com) networks from WeeChat
#
# Injected keeps you connected to IRC around the clock. This script talks to its
# HTTP API (https://injected-irc.com/developers.html) so WeeChat becomes one more
# client for those connections.
#
# Normal API calls go through weechat.hook_url. The live event stream is
# Server-Sent Events, which hook_url can't stream, so a tiny python helper
# process reads it and pipes the lines back to us.
#
# Needs WeeChat 4.1+ and python3. Setup is in README.md and /help injected.
#
# Copyright (C) 2026 rnocx <rnocx@nixsec.se>
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

import json
import random
import time
from collections import deque
from urllib.parse import quote

import weechat

SCRIPT_NAME = "injected"
SCRIPT_AUTHOR = "rnocx <rnocx@nixsec.se>"
SCRIPT_VERSION = "0.1.0"
SCRIPT_LICENSE = "GPL3"
SCRIPT_DESC = "Use Injected IRC networks through the Injected HTTP API"

OPTIONS = {
    "token": ("", "API token (inj_pat_...), evaluated so ${sec.data.injected_token} works"),
    "base_url": ("https://injected-irc.com/api/v1", "API base URL"),
    "python": ("python3", "Python interpreter that runs the event stream helper"),
    "autoconnect": ("on", "Connect when the script is loaded"),
    "history_lines": ("50", "History lines to fetch when a buffer is opened (0-500)"),
    "mark_read": ("on", "Move Injected's read marker when you switch to a buffer"),
    "sync_read": ("on", "Drop a buffer from the hotlist when it's read in another Injected client"),
    "show_joins": ("on", "Show joins, parts and quits"),
    "networks": ("*", "Comma-separated networks to attach to in WeeChat, by name or id; wildcards "
                      "work and \"!name\" leaves one out, so \"*,!efnet\" is everything but efnet "
                      "(empty: none). /injected attach and detach change this for you"),
}

CHANNEL_PREFIXES = "#&+!"
NICK_PREFIXES = "~&@%+"  # highest rank first
NICK_PREFIX_COLORS = {"~": "lightred", "&": "lightred", "@": "lightgreen",
                      "%": "lightmagenta", "+": "yellow"}
MODE_TO_PREFIX = {"q": "~", "a": "&", "o": "@", "h": "%", "v": "+"}

MAX_MESSAGE_BYTES = 400  # Injected's limit for one line
HTTP_TIMEOUT_MS = 30000
MAX_HTTP_ATTEMPTS = 6
# Injected allows 120 requests a minute per token. Stay below that so there's
# always room left to (re)open the event stream.
REQUESTS_PER_MINUTE = 100
MAX_RECONNECT_DELAY = 60

# Runs as `python3 -u -c STREAM_HELPER <url>`. The token arrives on stdin so it
# never shows up in `ps`. Output is one line per input line, tagged so we can
# tell them apart: "STATUS <code>", "ERROR <text>" or "L<sse line>".
STREAM_HELPER = r'''
import sys, urllib.request, urllib.error

def say(line):
    sys.stdout.write(line.replace("\n", " ") + "\n")
    sys.stdout.flush()

token = sys.stdin.readline().strip()
request = urllib.request.Request(sys.argv[1], headers={
    "Authorization": "Bearer " + token,
    "Accept": "text/event-stream",
    "Cache-Control": "no-cache",
    "User-Agent": "weechat-injected",
})
try:
    response = urllib.request.urlopen(request, timeout=90)
except urllib.error.HTTPError as e:
    say("STATUS %d %s" % (e.code, e.read().decode("utf-8", "replace")))
    sys.exit()
except Exception as e:
    say("ERROR %s" % e)
    sys.exit()

say("STATUS %d" % response.status)
try:
    for line in response:
        say("L" + line.decode("utf-8", "replace").rstrip("\r\n"))
except Exception as e:
    say("ERROR %s" % e)
'''


class Network:
    def __init__(self, data):
        self.id = data["id"]
        self.buffer = ""
        self.update(data)
        # fixed at creation, so renaming a network doesn't split its buffers
        self.slug = make_slug(self.name) or self.id

    def update(self, data):
        self.name = data.get("name") or data.get("host") or self.id
        self.host = data.get("host") or ""
        self.port = data.get("port") or ""
        state = data.get("state") or {}
        self.status = state.get("status", "disconnected")
        # the nick the server actually gave us, which may differ from the configured one
        self.nick = state.get("nickname") or data.get("nickname") or ""

    @property
    def attached(self):
        """Whether WeeChat shows this network, going by the networks option."""
        return network_wanted(self.id, self.name, self.slug)


class Chat:
    """A channel or private conversation, and the buffer showing it."""

    def __init__(self, network, name, kind):
        self.network = network
        self.name = name
        self.kind = kind  # "channel" or "private"
        self.buffer = ""
        self.members = {}  # lowercased nick -> (nick, prefix)
        self.newest = 0  # timestamp (ms) of the newest line shown
        self.read_upto = 0  # Injected's read marker (ms)
        self.history_loaded = False
        self.topic = ""
        self.waiting_for_history = False
        self.first_live_line = None
        self.members_loaded = False
        self.pending_history = None  # history that waits for the member list

    @property
    def is_channel(self):
        return self.kind == "channel"


class Stream:
    """State of the SSE helper process."""

    def __init__(self):
        self.hook = ""
        self.retry_timer = ""
        self.retry_delay = 1
        self.was_connected = False
        self.reset()

    def reset(self):
        self.partial_line = ""
        self.event_name = ""
        self.data_lines = []
        self.http_status = None


connected = False
account = {}  # from GET /me
session = 0  # bumped on every connect/disconnect, so stale login replies are ignored
networks = {}  # network id -> Network
chats = {}  # (network id, lowercased name) -> Chat
buffers = {}  # buffer pointer -> Network (server buffer) or Chat
pending_joins = set()  # (network id, lowercased channel) joined from here
stream = Stream()
request_queue = deque()
recent_requests = deque()  # when each request in the last minute was sent
queue_timer = ""
http_requests = {}  # request id -> the request, so it can be retried
http_retries = {}
http_counter = 0


# Small helpers

def option(name):
    return weechat.config_get_plugin(name)


def option_on(name):
    return weechat.config_string_to_boolean(option(name)) == 1


def get_token():
    return weechat.string_eval_expression(option("token"), {}, {}, {}).strip()


def make_slug(name):
    return "".join(c if c.isalnum() or c in "-_" else "_" for c in name or "")


def network_masks():
    return [mask.strip() for mask in option("networks").split(",") if mask.strip()]


def network_wanted(*names, masks=None):
    """True if the networks option takes a network known by any of these names.

    One positive mask has to match and no "!mask" may match, whichever of the
    network's names (id, name, slug) they are written with.
    """
    names = [name for name in names if name]
    masks = network_masks() if masks is None else masks
    excluded = any(weechat.string_match(name, mask[1:], 0)
                   for mask in masks if mask.startswith("!") for name in names)
    included = any(weechat.string_match(name, mask, 0)
                   for mask in masks if not mask.startswith("!") for name in names)
    return included and not excluded


def is_channel(name):
    return bool(name) and name[0] in CHANNEL_PREFIXES


def say(message):
    weechat.prnt("", f"{weechat.prefix('network')}{SCRIPT_NAME}: {message}")


def say_error(message):
    weechat.prnt("", f"{weechat.prefix('error')}{SCRIPT_NAME}: {message}")


def colored(nick):
    return weechat.info_get("nick_color", nick) + nick + weechat.color("reset")


def nick_with_mode(chat, nick):
    """The nick as the prefix column shows it, with its channel mode: @bob, +alice."""
    _, mode = chat.members.get(nick.lower(), (nick, "")) if chat.is_channel else (nick, "")
    if not mode:
        return colored(nick)
    return weechat.color(NICK_PREFIX_COLORS.get(mode, "lightblue")) + mode + colored(nick)


def in_parens(text):
    return f" ({irc_colors(text)}{weechat.color('reset')})" if text else ""


def now_ms():
    return int(time.time() * 1000)


def find_chat(network, name):
    return chats.get((network.id, name.lower()))


def network_path(network, endpoint):
    return f"/networks/{quote(network.id, safe='')}/{endpoint}"


# HTTP

def api(method, path, body=None, on_success=None, params=None, attempt=1, urgent=False):
    """Queue an API request. Logging in and things you typed go ahead of bulk loading."""
    request = (method, path, body, on_success, params, attempt)
    if method == "GET" and not urgent:
        request_queue.append(request)
    else:
        request_queue.appendleft(request)
    send_queued_requests()


def send_queued_requests():
    """Send queued requests while staying under the rate limit."""
    global queue_timer
    now = time.time()
    while recent_requests and now - recent_requests[0] > 60:
        recent_requests.popleft()
    while request_queue and len(recent_requests) < REQUESTS_PER_MINUTE:
        recent_requests.append(now)
        send_request(*request_queue.popleft())
    if request_queue and not queue_timer:
        wait = 60 - (now - recent_requests[0]) + 0.5
        queue_timer = weechat.hook_timer(int(wait * 1000), 0, 1, "request_queue_cb", "")


def request_queue_cb(data, remaining_calls):
    global queue_timer
    queue_timer = ""
    send_queued_requests()
    return weechat.WEECHAT_RC_OK


def send_request(method, path, body, on_success, params, attempt):
    global http_counter
    token = get_token()
    if not token:
        say_error("no token set, see /help injected")
        return

    url = option("base_url").rstrip("/") + path
    if params:
        url += "?" + "&".join(f"{key}={quote(str(value), safe='')}" for key, value in params.items())

    headers = [f"Authorization: Bearer {token}",
               "Accept: application/json",
               f"User-Agent: weechat-injected/{SCRIPT_VERSION}"]
    options = {}
    if method != "GET":
        headers.append("Content-Type: application/json")
        options["postfields"] = json.dumps(body or {})
        if method != "POST":
            options["customrequest"] = method
    options["httpheader"] = "\n".join(headers)

    http_counter += 1
    request_id = str(http_counter)
    http_requests[request_id] = (method, path, body, on_success, params, attempt)
    weechat.hook_url(url, options, HTTP_TIMEOUT_MS, "http_done_cb", request_id)


def retry_after(output):
    for header in output.get("headers", "").splitlines():
        name, _, value = header.partition(":")
        if name.strip().lower() == "retry-after" and value.strip().isdigit():
            return int(value.strip())
    return 2


def http_done_cb(request_id, url, options, output):
    request = http_requests.pop(request_id, None)
    if not request:
        return weechat.WEECHAT_RC_OK
    method, path, body, on_success, params, attempt = request
    what = f"{method} {path}"
    status = int(output.get("response_code") or 0)
    try:
        response = json.loads(output.get("output") or "{}")
    except ValueError:
        response = {}
    if not isinstance(response, dict):
        response = {}

    if status == 429 and attempt < MAX_HTTP_ATTEMPTS:
        # Over the 120 requests/minute limit (easy right after connecting with
        # many buffers). Wait as told, spread out so the retries don't all land
        # at once, and try again.
        delay = retry_after(output) + random.uniform(0, 2 * attempt)
        http_retries[request_id] = (method, path, body, on_success, params, attempt + 1)
        weechat.hook_timer(int(delay * 1000), 0, 1, "http_retry_cb", request_id)
    elif status == 0:
        say_error(f"{what} failed: {output.get('error') or 'no response'}")
    elif status >= 400:
        message = f"{what}: HTTP {status} {response.get('code', '')}"
        if response.get("error"):
            message += f" - {response['error']}"
        say_error(message)
    elif on_success:
        try:
            on_success(response)
        except Exception as e:
            say_error(f"error handling {what}: {e!r}")
    return weechat.WEECHAT_RC_OK


def http_retry_cb(retry_id, remaining_calls):
    request = http_retries.pop(retry_id, None)
    if request:
        method, path, body, on_success, params, attempt = request
        api(method, path, body, on_success, params, attempt)
    return weechat.WEECHAT_RC_OK


# Buffers

def require_connection(buffer):
    """Refuse to send while WeeChat is detached from Injected."""
    if connected:
        return True
    weechat.prnt(buffer, f"{weechat.prefix('error')}Not connected to Injected, use /injected connect")
    return False


def buffer_input_cb(data, buffer, text):
    chat = buffers.get(buffer)
    if not require_connection(buffer):
        pass
    elif isinstance(chat, Network):
        weechat.prnt(buffer, f"{weechat.prefix('error')}This is a server buffer: "
                             "use /quote <raw line> or /join #channel")
    elif chat:
        for line in text.split("\n"):
            if line:
                send_message(chat.network, chat.name, line)
    return weechat.WEECHAT_RC_OK


def buffer_close_cb(data, buffer):
    # Closing only removes the buffer here. Leaving a channel is /part.
    owner = buffers.pop(buffer, None)
    if isinstance(owner, Network):
        owner.buffer = ""
    elif owner:
        owner.buffer = ""  # late history or member replies then print nowhere
        chats.pop((owner.network.id, owner.name.lower()), None)
    return weechat.WEECHAT_RC_OK


def open_buffer(name):
    return (weechat.buffer_search("python", name)
            or weechat.buffer_new(name, "buffer_input_cb", "", "buffer_close_cb", ""))


def set_nick_vars(buffer, network):
    weechat.buffer_set(buffer, "localvar_set_nick", network.nick)
    if network.nick:
        weechat.buffer_set(buffer, "highlight_words", network.nick)


def server_buffer(network):
    if network.buffer:
        return network.buffer
    buffer = open_buffer(f"server.{network.slug}")
    weechat.buffer_set(buffer, "short_name", network.slug)
    weechat.buffer_set(buffer, "title", f"Injected: {network.name} [{network.status}]")
    weechat.buffer_set(buffer, "localvar_set_type", "server")
    weechat.buffer_set(buffer, "localvar_set_server", network.slug)
    weechat.buffer_set(buffer, "localvar_set_channel", network.slug)
    set_nick_vars(buffer, network)
    network.buffer = buffer
    buffers[buffer] = network
    return buffer


def open_chat(network, name, kind=None, history=True):
    """Find the chat for a channel or nick, creating its buffer if needed.

    Pass history=False when a live event opens the buffer: the backlog would
    end up printed below the line that opened it.
    """
    chat = find_chat(network, name)
    if chat:
        return chat

    kind = kind or ("channel" if is_channel(name) else "private")
    chat = Chat(network, name, kind)
    chats[(network.id, name.lower())] = chat
    chat.buffer = buffer = open_buffer(f"{network.slug}.{name}")
    buffers[buffer] = chat

    weechat.buffer_set(buffer, "short_name", name)
    weechat.buffer_set(buffer, "localvar_set_type", kind)
    weechat.buffer_set(buffer, "localvar_set_server", network.slug)
    weechat.buffer_set(buffer, "localvar_set_channel", name)
    set_nick_vars(buffer, network)
    if chat.is_channel:
        weechat.buffer_set(buffer, "nicklist", "1")
        weechat.buffer_set(buffer, "nicklist_display_groups", "0")
        weechat.buffer_set(buffer, "title", name)
        load_members(chat)
    else:
        weechat.buffer_set(buffer, "title", f"Query with {name} ({network.name})")

    chat.history_loaded = True
    if history:
        load_history(chat)
    return chat


def update_nick(network, nick):
    network.nick = nick
    for buffer, owner in buffers.items():
        if owner is network or getattr(owner, "network", None) is network:
            set_nick_vars(buffer, network)


def chats_of(network):
    return [chat for chat in list(chats.values()) if chat.network is network]


# Nicklist

def nicklist_group(buffer, prefix):
    rank = NICK_PREFIXES.find(prefix) if prefix else -1
    if rank < 0:
        rank = len(NICK_PREFIXES)
    # WeeChat sorts groups by name and hides the "NNN|" part
    name = f"{rank:03d}|{prefix or 'normal'}"
    return (weechat.nicklist_search_group(buffer, "", name)
            or weechat.nicklist_add_group(buffer, "", name, "weechat.color.nicklist_group", 1))


def add_member(chat, nick, prefix=""):
    if not nick:
        return
    remove_member(chat, nick)
    chat.members[nick.lower()] = (nick, prefix)
    weechat.nicklist_add_nick(chat.buffer, nicklist_group(chat.buffer, prefix), nick,
                              weechat.info_get("nick_color", nick), prefix or " ",
                              NICK_PREFIX_COLORS.get(prefix, "lightblue"), 1)


def remove_member(chat, nick):
    """Remove a nick from the nicklist. Returns True if it was there."""
    if not nick:
        return False
    pointer = weechat.nicklist_search_nick(chat.buffer, "", nick)
    if pointer:
        weechat.nicklist_remove_nick(chat.buffer, pointer)
    return chat.members.pop(nick.lower(), None) is not None


def clear_members(chat):
    chat.members = {}
    weechat.nicklist_remove_all(chat.buffer)


def set_members(chat, users):
    clear_members(chat)
    for user in users or []:
        nick, prefix = parse_member(user)
        add_member(chat, nick, prefix)


def parse_member(user):
    """Members come as {nick, prefix, modes} dicts or as "@nick" strings."""
    if isinstance(user, str):
        nick = user.lstrip(NICK_PREFIXES)
        prefix = user[:1] if nick != user else ""
        return nick, prefix

    nick = user.get("nick") or user.get("nickname") or ""
    prefix = (user.get("prefix") or "")[:1]
    if not prefix:
        # no prefix given: use the highest-ranked mode the user has
        found = [MODE_TO_PREFIX.get(mode, mode) for mode in user.get("modes") or []]
        found = [p for p in found if p in NICK_PREFIXES]
        if found:
            prefix = min(found, key=NICK_PREFIXES.find)
    return nick, prefix


# Printing

def irc_colors(text):
    """Turn IRC bold/color codes into WeeChat colors."""
    return weechat.hook_modifier_exec("irc_color_decode", "1", text or "")


def print_line(buffer, timestamp, tags, prefix, text):
    if not buffer:
        return
    owner = buffers.get(buffer)
    if timestamp and isinstance(owner, Chat):
        saw_line(owner, timestamp)
        if owner.waiting_for_history and owner.first_live_line is None:
            owner.first_live_line = int(timestamp)
    # server text (MOTD, notices) can span several lines and end in \r\n
    for line in text.replace("\r", "").split("\n") or [""]:
        weechat.prnt_date_tags(buffer, int(timestamp or 0) // 1000, ",".join(tags),
                               f"{prefix}\t{line}")


def message_tags(kind, nick, own=False, backlog=False, private=False):
    color = weechat.info_get("nick_color_name", nick)
    tags = [f"injected_{kind}", f"nick_{nick}", f"prefix_nick_{color}",
            "no_log" if backlog else "log1"]
    if own:
        tags += ["self_msg", "no_highlight", "notify_none"]
    elif backlog:
        # old lines shouldn't light up the hotlist again
        tags += ["no_highlight", "notify_none"]
    else:
        tags.append("notify_private" if private else "notify_message")
    return tags


def print_message(chat, nick, text, timestamp, action=False, own=False, backlog=False):
    text = irc_colors(text)
    tags = message_tags("action" if action else "privmsg", nick, own, backlog,
                        private=not chat.is_channel)
    if action:
        print_line(chat.buffer, timestamp, tags + ["irc_action"], weechat.prefix("action"),
                   f"{colored(nick)} {text}")
    else:
        print_line(chat.buffer, timestamp, tags, nick_with_mode(chat, nick), text)
    saw_line(chat, timestamp)


def print_notice(buffer, nick, text, timestamp, own=False, backlog=False):
    tags = message_tags("notice", nick, own, backlog)
    if not nick:
        # connection chatter from the server itself shouldn't hit the hotlist
        tags = [t for t in tags if not t.startswith("notify_")] + ["notify_none"]
    sender = colored(nick) if nick else "server"
    print_line(buffer, timestamp, tags, weechat.prefix("network"),
               f"{weechat.color('green')}Notice{weechat.color('reset')}({sender}): {irc_colors(text)}")


recent_server_lines = {}  # (network id, text) -> when we printed it


def seen_recently(network, text):
    """True if this server text was already printed in the last few seconds."""
    now = time.time()
    for key, when in list(recent_server_lines.items()):
        if now - when > 5:
            del recent_server_lines[key]
    key = (network.id, text.strip())
    if key in recent_server_lines:
        return True
    recent_server_lines[key] = now
    return False


def print_info(buffer, timestamp, kind, prefix, text, nick="", backlog=False):
    """Status lines: joins, topics, modes and so on. These never notify."""
    tags = [f"injected_{kind}", f"nick_{nick}", "no_log" if backlog else "log1",
            "no_highlight", "notify_none"]
    if kind in ("join", "part", "quit"):
        tags.append("irc_smart_filter")
    print_line(buffer, timestamp, tags, weechat.prefix(prefix), text)


def saw_line(chat, timestamp):
    chat.newest = max(chat.newest, int(timestamp or 0))


def user_host(event):
    ident, host = event.get("ident"), event.get("hostname")
    if not (ident or host):
        return ""
    return (f" {weechat.color('chat_delimiters')}({weechat.color('chat_host')}{ident or '*'}@{host or '*'}"
            f"{weechat.color('chat_delimiters')}){weechat.color('reset')}")


def print_history_line(chat, message, backlog=True):
    """Print one message from GET /messages."""
    kind = message.get("type")
    nick = message.get("nick") or ""
    text = message.get("text") or ""
    when = message.get("timestamp") or 0
    buffer = chat.buffer

    if kind in ("privmsg", "action"):
        own = bool(nick) and nick == chat.network.nick
        print_message(chat, nick, text, when, kind == "action", own, backlog)
        return

    saw_line(chat, when)
    if kind == "topic" and not nick:
        # the topic sent on join, which Injected stores as "undefined changed the topic to: ..."
        topic = text.split("topic to:", 1)[-1].strip()
        if not topic:
            return
        text = f"Topic for {chat.name} is \"{topic}\""
    if kind == "notice":
        print_notice(buffer, nick, text, when, backlog=backlog)
        return
    if kind in ("join", "part", "quit") and not option_on("show_joins"):
        return

    # For everything else Injected already sends a readable sentence, like
    # "bob (~bob@host) has joined #chan" or "bob sets mode +o alice".
    text = irc_colors(text) or f"{nick} ({kind})"
    if nick and text.startswith(nick):
        text = colored(nick) + text[len(nick):]
    prefix = {"join": "join", "part": "quit", "quit": "quit", "kick": "quit"}.get(kind, "network")
    print_info(buffer, when, kind or "other", prefix, text, nick, backlog)


# Loading data from the API

def load_history(chat, missed_only=False):
    """Fetch recent history for a chat.

    With missed_only, only print lines newer than what we've shown: that's the
    gap after the event stream reconnects, so those lines log and notify as usual.
    """
    try:
        limit = max(0, min(500, int(option("history_lines"))))
    except ValueError:
        limit = 50
    if missed_only:
        limit = max(limit, 100)
    if not limit:
        return
    shown_before = chat.newest if missed_only else 0
    # Live lines can arrive while the request waits in the queue. The first one
    # marks where history should stop, or we'd print it twice.
    chat.first_live_line = None
    chat.waiting_for_history = True

    def show(response):
        chat.pending_history = None
        chat.waiting_for_history = False
        stop_at = chat.first_live_line or float("inf")
        messages = [m for m in response.get("messages") or []
                    if shown_before < (m.get("timestamp") or 0) < stop_at]
        if not messages or not chat.buffer:
            return
        for message in messages:
            print_history_line(chat, message, backlog=not missed_only)
        if not missed_only:
            print_line(chat.buffer, 0, ["no_log", "notify_none"], "",
                       f"{weechat.color('darkgray')}---- end of history ----")

    def done(response):
        if not chat.is_channel or chat.members_loaded:
            show(response)
            return
        # wait for the member list so the lines get nick modes (@, +), but not
        # forever in case that request fails
        chat.pending_history = lambda: show(response)
        pending_histories[id(chat)] = chat
        weechat.hook_timer(3000, 0, 1, "pending_history_cb", str(id(chat)))

    api("GET", network_path(chat.network, "messages"), on_success=done,
        params={"target": chat.name, "limit": limit})


pending_histories = {}  # id(chat) -> chat whose history waits for its members


def flush_pending_history(chat):
    pending_histories.pop(id(chat), None)
    if chat.pending_history:
        chat.pending_history()


def pending_history_cb(chat_id, remaining_calls):
    chat = pending_histories.get(int(chat_id))
    if chat:
        flush_pending_history(chat)
    return weechat.WEECHAT_RC_OK


def load_members(chat):
    def done(response):
        set_members(chat, response.get("members"))
        chat.members_loaded = True
        flush_pending_history(chat)

    api("GET", network_path(chat.network, "members"), params={"channel": chat.name},
        on_success=done)


def load_topics(network):
    def done(response):
        for channel in response.get("channels") or []:
            chat = find_chat(network, channel.get("name") or "")
            if chat:
                set_topic(chat, channel.get("topic"))
    api("GET", network_path(network, "channels"), on_success=done)


def set_topic(chat, topic):
    chat.topic = topic or ""
    weechat.buffer_set(chat.buffer, "title", irc_colors(topic) or chat.name)


def load_read_state(network):
    def done(response):
        for marker in response.get("readState") or []:
            chat = find_chat(network, marker.get("target") or "")
            if chat:
                chat.read_upto = max(chat.read_upto, int(marker.get("lastReadTimestamp") or 0))
    api("GET", network_path(network, "read-state"), on_success=done)


def load_chats(network, resync=False):
    """Open a buffer for every joined channel and past private chat."""
    def name_of(entry, *keys):
        if isinstance(entry, str):
            return entry
        return next((entry[key] for key in keys if entry.get(key)), "")

    def done(response):
        for entry in response.get("channels") or []:
            name = name_of(entry, "name", "target")
            if not name:
                continue
            chat = find_chat(network, name)
            if chat:
                load_members(chat)
            else:
                open_chat(network, name, "channel")
        if not resync:
            for entry in response.get("queries") or []:
                name = name_of(entry, "nick", "name", "target")
                if name:
                    open_chat(network, name, "private")
        load_topics(network)
        load_read_state(network)

    api("GET", network_path(network, "buffers"), on_success=done)


def open_network(network):
    """Open a network's server buffer and its channels and queries."""
    is_new = not network.buffer
    buffer = server_buffer(network)
    update_nick(network, network.nick)
    if is_new:
        print_info(buffer, 0, "status", "network",
                   f"Network {network.name} ({network.host}:{network.port}) "
                   f"is {network.status} as {network.nick}")
    load_chats(network)


def close_network(network):
    """Close a network's buffers here. Nothing changes on Injected."""
    for chat in chats_of(network):
        weechat.buffer_close(chat.buffer)
    if network.buffer:
        weechat.buffer_close(network.buffer)


def load_networks(after_reconnect=False):
    def done(response):
        for data in response.get("networks") or []:
            network = networks.get(data["id"])
            if network:
                network.update(data)
            else:
                network = networks[data["id"]] = Network(data)
            # detached networks are known (for /injected net and attach) but get no buffers
            if network.attached:
                open_network(network)
        if after_reconnect:
            for chat in list(chats.values()):
                load_history(chat, missed_only=True)

    api("GET", "/networks", on_success=done)


# Sending

def send_message(network, target, text, kind="message"):
    for chunk in split_utf8(text, MAX_MESSAGE_BYTES):
        body = {"target": target, "text": chunk}
        if kind != "message":
            body["type"] = kind
        on_success = None
        if kind == "notice":
            # notices don't come back on the event stream, so echo them ourselves
            def on_success(response, chunk=chunk):
                chat = find_chat(network, target)
                buffer = chat.buffer if chat else server_buffer(network)
                print_notice(buffer, network.nick, f"-> {target}: {chunk}",
                             response.get("timestamp") or now_ms(), own=True)
        api("POST", network_path(network, "messages"), body, on_success)


def split_utf8(text, limit):
    """Split text into pieces of at most `limit` bytes, never inside a character."""
    pieces, current, size = [], "", 0
    for char in text:
        char_size = len(char.encode("utf-8"))
        if size + char_size > limit:
            pieces.append(current)
            current, size = "", 0
        current += char
        size += char_size
    if current:
        pieces.append(current)
    return pieces


# Event stream

def start_stream():
    stop_stream()
    token = get_token()
    if not token:
        say_error("no token set, see /help injected")
        return

    stream.reset()
    recent_requests.append(time.time())  # opening the stream counts toward the limit
    url = option("base_url").rstrip("/") + "/events"
    hook = weechat.hook_process_hashtable(
        option("python") or "python3",
        {"arg1": "-u", "arg2": "-c", "arg3": STREAM_HELPER, "arg4": url,
         "stdin": "1", "buffer_flush": "1"},
        0, "stream_output_cb", "")
    if not hook:
        say_error("couldn't start the event stream helper")
        return
    weechat.hook_set(hook, "stdin", token + "\n")
    weechat.hook_set(hook, "stdin_close", "")
    stream.hook = hook


def stop_stream():
    if stream.retry_timer:
        weechat.unhook(stream.retry_timer)
        stream.retry_timer = ""
    if stream.hook:
        hook, stream.hook = stream.hook, ""
        weechat.unhook(hook)


def schedule_reconnect():
    if not connected:
        return
    delay = stream.retry_delay
    stream.retry_delay = min(delay * 2, MAX_RECONNECT_DELAY)
    say(f"event stream closed, reconnecting in {delay}s")
    stream.retry_timer = weechat.hook_timer(delay * 1000, 0, 1, "reconnect_timer_cb", "")


def reconnect_timer_cb(data, remaining_calls):
    stream.retry_timer = ""
    if connected:
        start_stream()
    return weechat.WEECHAT_RC_OK


def stream_output_cb(data, command, return_code, out, err):
    global connected
    if out:
        lines = (stream.partial_line + out).split("\n")
        stream.partial_line = lines.pop()
        for line in lines:
            handle_helper_line(line)

    still_running = return_code == weechat.WEECHAT_HOOK_PROCESS_RUNNING
    if still_running:
        return weechat.WEECHAT_RC_OK

    stream.hook = ""
    if return_code == weechat.WEECHAT_HOOK_PROCESS_ERROR:
        say_error(f"couldn't run the event stream helper ({option('python') or 'python3'})")
    if err.strip():
        say_error(f"event stream helper: {err.strip()[:500]}")
    if stream.http_status == 401:
        say_error("the API token was rejected (401), not reconnecting")
        connected = False
    else:
        schedule_reconnect()
    return weechat.WEECHAT_RC_OK


def handle_helper_line(line):
    if line.startswith("STATUS "):
        _, code, *details = line.split(" ", 2)
        stream.http_status = int(code) if code.isdigit() else 0
        if stream.http_status != 200:
            say_error(f"event stream: HTTP {code} {' '.join(details)}")
    elif line.startswith("ERROR "):
        say_error(f"event stream: {line[6:]}")
    elif line.startswith("L"):
        handle_sse_line(line[1:])


def handle_sse_line(line):
    # https://developer.mozilla.org/docs/Web/API/Server-sent_events/Using_server-sent_events
    if line == "":
        if stream.data_lines:
            name = stream.event_name or "message"
            payload = "\n".join(stream.data_lines)
            try:
                event = json.loads(payload)
            except ValueError:
                event = {"raw": payload}
            try:
                handle_event(name, event if isinstance(event, dict) else {"value": event})
            except Exception as e:
                say_error(f"error handling {name} event: {e!r}")
        stream.event_name, stream.data_lines = "", []
    elif not line.startswith(":"):  # ":" lines are keep-alive comments
        field, _, value = line.partition(":")
        if value.startswith(" "):
            value = value[1:]
        if field == "event":
            stream.event_name = value
        elif field == "data":
            stream.data_lines.append(value)


# Event handlers

def handle_event(name, event):
    if name == "ready":
        stream.retry_delay = 1
        say("event stream connected")
        if stream.was_connected:
            # events aren't replayed, so catch up on what we missed
            load_networks(after_reconnect=True)
        stream.was_connected = True
        return

    network = networks.get(event.get("serverId"))
    if not network:
        if event.get("serverId") and name in ("connection-state", "channels-sync"):
            load_networks()  # a network we haven't seen yet
        return
    if not network.attached:
        return
    handler = EVENT_HANDLERS.get(name)
    if handler:
        handler(network, event)


def on_message(network, event):
    nick = event.get("nick") or ""
    channel = event.get("channel") or ""
    own = bool(event.get("self")) or nick == network.nick
    # For a private message, "channel" is our own nick when someone writes to
    # us, and the other person's nick when we write to them.
    name = channel if is_channel(channel) or own else nick
    if not name:
        return
    chat = open_chat(network, name, history=False)
    text = event.get("message") or ""
    timestamp = event.get("timestamp") or now_ms()
    if text.startswith("\x01") and not event.get("isAction"):
        ctcp = text.strip("\x01")
        who = f"to {chat.name}" if own else f"from {colored(nick)}"
        print_info(chat.buffer, timestamp, "ctcp", "network", f"CTCP {ctcp} {who}", nick)
        return
    print_message(chat, nick, text, timestamp, bool(event.get("isAction")), own)
    if own:
        # we wrote here, maybe from another client, so it counts as read
        chat.read_upto = max(chat.read_upto, chat.newest)


def on_notice(network, event):
    target = event.get("target") or ""
    nick = event.get("nick") or ""
    if is_channel(target):
        chat = open_chat(network, target, history=False)
    else:
        chat = find_chat(network, nick)
    text = event.get("message") or ""
    if not chat and not nick and seen_recently(network, text):
        return
    buffer = chat.buffer if chat else server_buffer(network)
    print_notice(buffer, nick, text, event.get("timestamp") or now_ms())


def on_join(network, event):
    nick, channel = event.get("nick") or "", event.get("channel") or ""
    if not channel:
        return
    if nick == network.nick:
        chat = open_chat(network, channel, "channel", history=False)
        if (network.id, channel.lower()) in pending_joins:
            # we joined from this WeeChat, so switch to it like the irc plugin does
            pending_joins.discard((network.id, channel.lower()))
            weechat.buffer_set(chat.buffer, "display", "1")
    else:
        chat = find_chat(network, channel)
        if not chat:
            return
        add_member(chat, nick)
    if option_on("show_joins"):
        print_info(chat.buffer, event.get("timestamp"), "join", "join",
                   f"{colored(nick)}{user_host(event)} has joined {channel}", nick)


def on_part(network, event):
    nick, channel = event.get("nick") or "", event.get("channel") or ""
    chat = find_chat(network, channel)
    if not chat:
        return
    remove_member(chat, nick)
    if option_on("show_joins") or nick == network.nick:
        print_info(chat.buffer, event.get("timestamp"), "part", "quit",
                   f"{colored(nick)}{user_host(event)} has left {channel}{in_parens(event.get('reason'))}",
                   nick)
    if nick == network.nick:
        clear_members(chat)


def on_quit(network, event):
    nick = event.get("nick") or ""
    for chat in chats_of(network):
        if chat.is_channel:
            was_here = remove_member(chat, nick)
        else:
            was_here = chat.name.lower() == nick.lower()
        if was_here and option_on("show_joins"):
            print_info(chat.buffer, event.get("timestamp"), "quit", "quit",
                       f"{colored(nick)}{user_host(event)} has quit{in_parens(event.get('reason'))}", nick)


def on_kick(network, event):
    kicker, kicked = event.get("nick") or "", event.get("kicked") or ""
    chat = find_chat(network, event.get("channel") or "")
    if not chat:
        return
    remove_member(chat, kicked)
    print_info(chat.buffer, event.get("timestamp"), "kick", "quit",
               f"{colored(kicker)} has kicked {colored(kicked)}{in_parens(event.get('reason'))}", kicker)
    if kicked == network.nick:
        clear_members(chat)


def on_nick(network, event):
    old, new = event.get("oldNick") or "", event.get("newNick") or ""
    if not (old and new):
        return
    if old == network.nick:
        update_nick(network, new)
        print_info(server_buffer(network), event.get("timestamp"), "nick", "network",
                   f"You are now known as {colored(new)}")
    for chat in chats_of(network):
        if chat.is_channel and old.lower() in chat.members:
            _, prefix = chat.members[old.lower()]
            remove_member(chat, old)
            add_member(chat, new, prefix)
        elif chat.name.lower() != old.lower():
            continue
        print_info(chat.buffer, event.get("timestamp"), "nick", "network",
                   f"{colored(old)} is now known as {colored(new)}", new)


def on_topic(network, event):
    chat = find_chat(network, event.get("channel") or "")
    if not chat:
        return
    topic = event.get("topic") or ""
    set_topic(chat, topic)
    shown = f"\"{irc_colors(topic)}{weechat.color('reset')}\""
    if event.get("nick"):
        text = f"{colored(event['nick'])} has changed topic for {chat.name} to {shown}"
    elif topic:
        text = f"Topic for {chat.name} is {shown}"
    else:
        return  # joined a channel without a topic
    print_info(chat.buffer, event.get("timestamp"), "topic", "network", text)


def on_mode(network, event):
    target = event.get("target") or ""
    params = event.get("params") or []
    if isinstance(params, list):
        params = " ".join(map(str, params))
    text = (f"Mode {target} [{event.get('modes') or ''}{' ' + params if params else ''}] "
            f"by {colored(event.get('nick') or 'server')}")
    chat = find_chat(network, target) if is_channel(target) else None
    if chat:
        print_info(chat.buffer, event.get("timestamp"), "mode", "network", text)
        load_members(chat)  # simplest way to get the new prefixes right
    else:
        print_info(server_buffer(network), event.get("timestamp"), "mode", "network", text)


def on_invite(network, event):
    buffer = server_buffer(network)
    channel = event.get("channel")
    print_info(buffer, event.get("timestamp"), "invite", "network",
               f"{colored(event.get('nick') or '')} has invited you to {channel} (/join {channel})")
    weechat.buffer_set(buffer, "hotlist", "2")


def on_connection_state(network, event):
    network.status = event.get("status") or network.status
    if event.get("nickname"):
        update_nick(network, event["nickname"])
    buffer = server_buffer(network)
    weechat.buffer_set(buffer, "title", f"Injected: {network.name} [{network.status}]")
    error = event.get("error")
    print_info(buffer, event.get("timestamp"), "connection", "error" if error else "network",
               f"Network {network.name}: {network.status}{in_parens(error)}")


def on_channels_sync(network, event):
    load_chats(network, resync=True)


def on_user_list(network, event):
    chat = find_chat(network, event.get("channel") or "")
    if chat:
        set_members(chat, event.get("users"))


def on_channel_info(network, event):
    chat = find_chat(network, event.get("channel") or "")
    if chat and event.get("topic") is not None:
        set_topic(chat, event["topic"])


def on_whois(network, event):
    buffer = weechat.current_buffer()
    owner = buffers.get(buffer)
    if not (owner is network or getattr(owner, "network", None) is network):
        buffer = server_buffer(network)
    delim = weechat.color("chat_delimiters")
    start = f"{delim}[{colored(event.get('nick') or '?')}{delim}] "
    lines = [f"{start}({event.get('ident')}@{event.get('hostname')}): {event.get('realname') or ''}"]
    for key in ("account", "server", "channels", "idle", "away"):
        value = event.get(key)
        if isinstance(value, list):
            value = " ".join(map(str, value))
        if value:
            lines.append(f"{start}{key}: {value}")
    for line in lines:
        print_info(buffer, event.get("timestamp"), "whois", "network", line + weechat.color("reset"))


def on_error(network, event):
    chat = find_chat(network, event.get("channel") or event.get("nick") or "")
    buffer = chat.buffer if chat else server_buffer(network)
    reason = event.get("reason")
    print_info(buffer, event.get("timestamp"), "error", "error",
               (event.get("error") or "error") + (f": {reason}" if reason else ""))


def on_read_state(network, event):
    chat = find_chat(network, event.get("target") or "")
    if not chat:
        return
    read_upto = int(event.get("lastReadTimestamp") or 0)
    chat.read_upto = max(chat.read_upto, read_upto)
    if option_on("sync_read") and read_upto >= chat.newest:
        weechat.buffer_set(chat.buffer, "hotlist", "-1")


def on_server_text(network, event):
    """motd, wallops and server notices go to the server buffer."""
    text = event.get("message") or event.get("text") or event.get("motd") or ""
    if isinstance(text, list):
        text = "\n".join(map(str, text))
    if seen_recently(network, str(text)):
        return
    sender = f"{colored(event['nick'])} " if event.get("nick") else ""
    for line in irc_colors(str(text)).splitlines():
        print_info(server_buffer(network), event.get("timestamp"), "server", "network", sender + line)


EVENT_HANDLERS = {
    "message": on_message,
    "notice": on_notice,
    "join": on_join,
    "part": on_part,
    "quit": on_quit,
    "kick": on_kick,
    "nick": on_nick,
    "topic": on_topic,
    "mode": on_mode,
    "invite": on_invite,
    "connection-state": on_connection_state,
    "channels-sync": on_channels_sync,
    "user-list": on_user_list,
    "channel-info": on_channel_info,
    "whois": on_whois,
    "error": on_error,
    "read-state": on_read_state,
    "motd": on_server_text,
    "wallops": on_server_text,
    "snotice": on_server_text,
}


# Read markers

def buffer_switch_cb(data, signal, buffer):
    chat = buffers.get(buffer)
    if not connected or not isinstance(chat, Chat):
        return weechat.WEECHAT_RC_OK
    if option_on("mark_read") and chat.newest > chat.read_upto:
        mark_read(chat)
    return weechat.WEECHAT_RC_OK


def mark_read(chat):
    chat.read_upto = chat.newest

    def done(response):
        # the server only moves markers forward, so trust what it sends back
        chat.read_upto = max(chat.read_upto, int(response.get("lastReadTimestamp") or 0))

    api("PUT", network_path(chat.network, "read-state"),
        {"target": chat.name, "lastReadTimestamp": chat.newest}, done)


# /injected

def connect():
    global session
    session += 1
    this_session = session

    def logged_in(me):
        global connected
        if this_session != session:
            return  # a newer connect or a disconnect happened meanwhile
        account.update(me)
        token = me.get("token") or {}
        say(f"logged in as {me.get('username')} (plan: {me.get('plan')}, "
            f"token \"{token.get('name')}\", scopes: {','.join(token.get('scopes') or [])})")
        connected = True
        stream.retry_delay = 1
        stream.was_connected = False
        start_stream()
        # buffers still open from before get refilled and catch up on missed lines
        load_networks(after_reconnect=bool(chats))

    if connected:
        say("already connected, use /injected reconnect to start over")
        return
    if not get_token():
        say_error('set a token first: /set plugins.var.python.injected.token "${sec.data.injected_token}"')
        return
    api("GET", "/me", on_success=logged_in, urgent=True)


def disconnect(close_buffers=True):
    """Detach from Injected. /injected reconnect keeps the buffers open."""
    global connected, session
    connected = False
    session += 1
    stop_stream()
    pending_joins.clear()
    # history and nicklist loads for the old session are pointless now
    for request in list(request_queue):
        if request[0] == "GET":
            request_queue.remove(request)
    if close_buffers:
        # buffer_close_cb forgets each chat and server buffer as it goes
        for buffer in list(buffers):
            weechat.buffer_close(buffer)
        networks.clear()
    else:
        # like the irc plugin: say so in every buffer and empty the nicklists,
        # they'll be refilled on the next connect
        for buffer, owner in list(buffers.items()):
            print_info(buffer, 0, "disconnect", "network",
                       "Disconnected from Injected (your IRC connections stay up there)")
            if isinstance(owner, Chat) and owner.is_channel:
                clear_members(owner)
    say("disconnected from the API (Injected keeps your IRC connections up, "
        "use /injected net disconnect to take a network off IRC)")


def find_network(name):
    for network in networks.values():
        if name in (network.id, network.name) or name.lower() == network.slug.lower():
            return network
    return None


def context(buffer):
    """The (network, chat) a buffer belongs to. chat is None for server buffers."""
    owner = buffers.get(buffer)
    if isinstance(owner, Chat):
        return owner.network, owner
    return owner, None


def list_networks():
    def done(response):
        for data in response.get("networks") or []:
            state = data.get("state") or {}
            name = data.get("name") or data.get("host") or data.get("id")
            shown = "attached" if network_wanted(data.get("id"), name, make_slug(name)) else "detached"
            say(f"  {name}  {data.get('host')}:{data.get('port')}  {state.get('status')}  "
                f"nick={state.get('nickname')}  channels={state.get('channelCount')}  "
                f"{shown}  id={data.get('id')}")
    api("GET", "/networks", on_success=done)


# Choosing which networks WeeChat shows

def attach_command(words, buffer, attach):
    """/injected attach <network> and /injected detach [<network>]"""
    verb = "attach" if attach else "detach"
    if words:
        network = find_network(words[0])
        name = network.slug if network else words[0]
        if not network and connected:
            say_error(f"unknown network {words[0]!r}, see /injected list")
            return
    else:
        network = context(buffer)[0]
        if not network:
            say_error(f"usage: /injected {verb} <network>")
            return
        name = network.slug
    names = [network.id, network.name, network.slug] if network else [name]

    if network_wanted(*names) == attach:
        say(f"{name} is already {verb}ed")
        return
    # drop entries naming this network, then add one if the rest still disagree
    lowered = {n.lower() for n in names}
    masks = [mask for mask in network_masks() if mask.lstrip("!").lower() not in lowered]
    if network_wanted(*names, masks=masks) != attach:
        masks.append(name if attach else f"!{name}")
    weechat.config_set_plugin("networks", ",".join(masks))
    # networks_option_cb opens or closes the buffers
    if not connected:
        say(f"{name} will be {verb}ed when you connect")


def networks_option_cb(data, option_name, value):
    """Open or close buffers to match the networks option."""
    if not connected:
        return weechat.WEECHAT_RC_OK
    for network in list(networks.values()):
        is_open = bool(network.buffer or chats_of(network))
        if network.attached and not is_open:
            open_network(network)
            say(f"attached {network.name}")
        elif not network.attached and is_open:
            close_network(network)
            say(f"detached {network.name} (it stays connected on Injected)")
    return weechat.WEECHAT_RC_OK


# Managing networks on Injected (needs the token's "manage" scope)

# setting name -> (API field, kind of value)
NETWORK_SETTINGS = {
    "name": ("name", "text"),
    "host": ("host", "text"),
    "port": ("port", "number"),
    "tls": ("ssl", "bool"),
    "insecure": ("acceptInvalidCert", "bool"),
    "nick": ("nickname", "text"),
    "username": ("username", "text"),
    "realname": ("realname", "text"),
    "password": ("password", "secret"),
    "sasl_username": ("saslUsername", "text"),
    "sasl_password": ("saslPassword", "secret"),
    "autoconnect": ("autoConnect", "bool"),
    "autojoin": ("autoJoinChannels", "list"),
    "commands": ("performCommands", "commands"),
    "keepnick": ("keepNick", "bool"),
}
FLAGS = {  # -flag shortcuts for /injected net add and set
    "-tls": ("ssl", True), "-notls": ("ssl", False),
    "-insecure": ("acceptInvalidCert", True),
    "-autoconnect": ("autoConnect", True), "-noautoconnect": ("autoConnect", False),
    "-keepnick": ("keepNick", True),
}
# Injected forgets these when the host, port or TLS settings change
SECRETS = ("password", "saslUsername", "saslPassword", "performCommands")


def setting_value(kind, value):
    if kind == "bool":
        if value.lower() not in ("on", "off", "yes", "no", "true", "false", "1", "0"):
            raise ValueError(f"expected on or off, not {value!r}")
        return weechat.config_string_to_boolean(value) == 1
    if kind == "number":
        return int(value)
    if kind == "secret":
        # lets you write ${sec.data.name} so the password stays out of your history
        return weechat.string_eval_expression(value, {}, {}, {})
    if kind == "list":
        return [item for item in value.replace(" ", ",").split(",") if item]
    if kind == "commands":
        return [command.strip() for command in value.split(";") if command.strip()]
    return value


def parse_network_options(words):
    """Turn ["-notls", "-nick=bob", "-autojoin=#a,#b"] into API fields."""
    fields = {}
    for word in words:
        if word.lower() in FLAGS:
            field, value = FLAGS[word.lower()]
            fields[field] = value
            continue
        name, has_value, value = word.lstrip("-").partition("=")
        if not word.startswith("-") or not has_value or name.lower() not in NETWORK_SETTINGS:
            raise ValueError(f"unknown option {word!r}")
        field, kind = NETWORK_SETTINGS[name.lower()]
        fields[field] = setting_value(kind, value)
    return fields


def drops_secrets(fields):
    return ("host" in fields or "port" in fields or fields.get("ssl") is False
            or fields.get("acceptInvalidCert") is True)


def add_network(words):
    """/injected net add <name> <host>[/<port>] [options]"""
    if len(words) < 2:
        say_error("usage: /injected net add <name> <host>[/<port>] [-nick=...] [options]")
        return
    name, address = words[0], words[1]
    host, _, port = address.partition("/")
    try:
        fields = parse_network_options(words[2:])
        if port:
            fields["port"] = int(port)
    except ValueError as e:
        say_error(str(e))
        return
    fields.update(name=name, host=host)
    fields.setdefault("nickname", account.get("username") or "")
    if not fields["nickname"]:
        say_error("give a nick with -nick=...")
        return

    def done(response):
        data = response.get("network")
        if not data:
            say_error("Injected didn't return the new network")
            return
        network = networks[data["id"]] = Network(data)
        if network.attached:
            server_buffer(network)
        else:
            attach_command([network.slug], "", True)  # you added it here, so show it
        if response.get("ok") is False:
            say_error(f"added {network.name}, but it couldn't connect: {response.get('connectError')}")
        else:
            say(f"added {network.name}, Injected is connecting it")

    api("POST", "/networks", fields, done)


def change_network(network, words, rest):
    """/injected net set <network> <setting> <value>, or -setting=value options"""
    try:
        if words[0].startswith("-"):
            fields = parse_network_options(words)
        else:
            setting = words[0].lower()
            if setting not in NETWORK_SETTINGS:
                raise ValueError(f"unknown setting {words[0]!r}, one of: {', '.join(NETWORK_SETTINGS)}")
            value = rest.split(None, 1)[1] if len(rest.split(None, 1)) > 1 else ""
            field, kind = NETWORK_SETTINGS[setting]
            fields = {field: setting_value(kind, value)}
    except (ValueError, IndexError) as e:
        say_error(str(e) or "usage: /injected net set <network> <setting> <value>")
        return

    def done(response):
        data = response.get("network") or (response if response.get("id") else None)
        if data:
            network.update(data)
        setting_names = {field: name for name, (field, _) in NETWORK_SETTINGS.items()}
        changed = ", ".join(setting_names.get(field, field) for field in fields)
        say(f"saved {changed} for {network.name}")
        if drops_secrets(fields) and not any(field in fields for field in SECRETS):
            say("note: Injected forgets the server password, SASL login and connect commands when "
                "the host, port or TLS settings change, so set them again if you had any")

    api("PATCH", f"/networks/{quote(network.id, safe='')}", fields, done)


def delete_network(network):
    def done(_):
        close_network(network)
        networks.pop(network.id, None)
        say(f"deleted {network.name} from Injected (its message history is kept there)")

    api("DELETE", f"/networks/{quote(network.id, safe='')}", on_success=done)


def show_network(network):
    def done(data):
        state = data.get("state") or {}
        flood = data.get("floodProtection") or {}
        lines = [
            f"{data.get('name')} (id {data.get('id')})",
            f"  server:      {data.get('host')}/{data.get('port')}  tls={data.get('ssl')}  "
            f"insecure={data.get('acceptInvalidCert')}",
            f"  status:      {state.get('status')} as {state.get('nickname')}, "
            f"{state.get('channelCount')} channels" + in_parens(state.get("lastError")),
            f"  nick:        {data.get('nickname')}  username={data.get('username')}  "
            f"realname={data.get('realname')}",
            f"  password:    {'set' if data.get('hasPassword') else 'none'}  "
            f"sasl={data.get('saslUsername') or 'none'}"
            f"{' (password set)' if data.get('hasSaslPassword') else ''}",
            f"  autoconnect: {data.get('autoConnect')}  keepnick={data.get('keepNick')}  "
            f"connect commands={data.get('performCommandCount')}",
            f"  autojoin:    {' '.join(data.get('autoJoinChannels') or []) or 'none'}",
            f"  flood:       {'on' if flood.get('enabled') else 'off'}, "
            f"{flood.get('burstCount')} lines per {flood.get('burstInterval')} ms",
        ]
        if data.get("bouncer"):
            lines.append("  uses Injected's ZNC backend (delete it in Injected itself)")
        for line in lines:
            say(line)

    api("GET", f"/networks/{quote(network.id, safe='')}", on_success=done)


def complete_networks_cb(data, item, buffer, completion):
    for network in networks.values():
        weechat.completion_list_add(completion, network.slug, 0, weechat.WEECHAT_LIST_POS_SORT)
    return weechat.WEECHAT_RC_OK


def complete_settings_cb(data, item, buffer, completion):
    for setting in NETWORK_SETTINGS:
        weechat.completion_list_add(completion, setting, 0, weechat.WEECHAT_LIST_POS_SORT)
    return weechat.WEECHAT_RC_OK


def network_command(buffer, words, args):
    """/injected net <action> ..."""
    action = words[0].lower() if words else ""
    if action == "add":
        add_network(words[1:])
        return

    # everything else takes a network name, or uses the current buffer's network
    explicit = len(words) > 1 and find_network(words[1])
    network = explicit or context(buffer)[0]
    rest_words = words[2:] if explicit else words[1:]
    if not network:
        say_error("unknown network: give its name, or run this from one of its buffers")
    elif action in ("connect", "disconnect", "reconnect"):
        api("POST", network_path(network, action),
            on_success=lambda _: say(f"{action} requested for {network.name}"))
    elif action == "show":
        show_network(network)
    elif action == "set":
        if not rest_words:
            say_error("usage: /injected net set [<network>] <setting> <value>  "
                      f"(settings: {', '.join(NETWORK_SETTINGS)})")
        else:
            rest = args.split(None, 3 if explicit else 2)[-1]
            change_network(network, rest_words, rest)
    elif action == "del":
        if "-yes" not in rest_words:
            say_error(f"this removes {network.name} from Injected, run "
                      f"/injected net del {network.slug} -yes to confirm")
        else:
            delete_network(network)
    else:
        say_error("usage: /injected net add|set|show|del|connect|disconnect|reconnect ...")


def injected_command_cb(data, buffer, args):
    words = args.split()
    action = words[0].lower() if words else "status"

    if action == "connect":
        connect()
    elif action == "disconnect":
        disconnect()
    elif action == "reconnect":
        disconnect(close_buffers=False)
        connect()
    elif action == "status":
        say(f"api: {'connected' if connected else 'disconnected'}, "
            f"stream: {'running' if stream.hook else 'stopped'}")
        for network in networks.values():
            say(f"  {network.name} [{network.status}] nick={network.nick} "
                f"{'attached' if network.attached else 'detached'} id={network.id}")
    elif action == "list":
        list_networks()
    elif action in ("attach", "detach"):
        attach_command(words[1:], buffer, action == "attach")
    elif action == "net":
        network_command(buffer, words[1:], args)
    elif action == "history":
        network, chat = context(buffer)
        if not chat:
            say_error("run /injected history in a channel or query buffer")
        else:
            limit = words[1] if len(words) > 1 else option("history_lines")
            api("GET", network_path(network, "messages"), params={"target": chat.name, "limit": limit},
                on_success=lambda response: [print_history_line(chat, m)
                                             for m in response.get("messages") or []])
    else:
        weechat.command("", "/help injected")
    return weechat.WEECHAT_RC_OK


# IRC commands typed in Injected buffers
#
# Each handler gets (network, chat, args, buffer) and returns False when the
# arguments are wrong, so the usage line gets printed.

def channel_and_rest(chat, args):
    """Split "[#channel] rest", defaulting to the current channel."""
    first, _, rest = args.partition(" ")
    if is_channel(first):
        return first, rest
    return (chat.name if chat and chat.is_channel else ""), args


def cmd_me(network, chat, args, buffer):
    if chat:
        send_message(network, chat.name, args, "action")


def cmd_msg(network, chat, args, buffer):
    target, _, text = args.partition(" ")
    if not text:
        return False
    send_message(network, target, text)


def cmd_notice(network, chat, args, buffer):
    target, _, text = args.partition(" ")
    if not text:
        return False
    send_message(network, target, text, "notice")


def cmd_query(network, chat, args, buffer):
    nick, _, text = args.partition(" ")
    if not nick:
        return False
    weechat.buffer_set(open_chat(network, nick, "private").buffer, "display", "1")
    if text:
        send_message(network, nick, text)


def cmd_join(network, chat, args, buffer):
    words = args.split()
    if not words:
        return False
    keys = words[1].split(",") if len(words) > 1 else []
    for i, channel in enumerate(words[0].split(",")):
        if not is_channel(channel):
            channel = "#" + channel
        body = {"channel": channel}
        if i < len(keys) and keys[i]:
            body["key"] = keys[i]
        pending_joins.add((network.id, channel.lower()))
        api("POST", network_path(network, "join"), body)


def cmd_part(network, chat, args, buffer):
    channel, reason = channel_and_rest(chat, args)
    if not channel:
        return False
    body = {"channel": channel}
    if reason:
        body["reason"] = reason
    api("POST", network_path(network, "part"), body)


def cmd_topic(network, chat, args, buffer):
    channel, topic = channel_and_rest(chat, args)
    if not channel:
        return False
    if topic:
        api("POST", network_path(network, "topic"), {"channel": channel, "topic": topic})
    else:
        target = find_chat(network, channel)
        current = irc_colors(target.topic) if target and target.topic else "(no topic set)"
        weechat.prnt(buffer, f"{weechat.prefix('network')}Topic for {channel}: {current}")


def cmd_nick(network, chat, args, buffer):
    if not args.strip():
        return False
    api("POST", network_path(network, "nick"), {"nick": args.split()[0]})


def cmd_away(network, chat, args, buffer):
    status = f"You are now away: {args}" if args else "You are no longer away"
    api("POST", network_path(network, "away"), {"message": args},
        lambda _: print_info(server_buffer(network), 0, "away", "network", status))


def send_raw(network, line):
    api("POST", network_path(network, "raw"), {"line": line.strip()})


def cmd_quote(network, chat, args, buffer):
    if not args.strip():
        return False
    # replies only show up when Injected has an event for them (whois, names, errors...)
    print_info(buffer, 0, "quote", "network", f"-> {args.strip()}")
    send_raw(network, args)


def cmd_kick(network, chat, args, buffer):
    if not args.strip():
        return False
    first, _, rest = args.partition(" ")
    if chat and chat.is_channel and not is_channel(first):
        # /kick nick [reason] in the current channel
        send_raw(network, f"KICK {chat.name} {first}" + (f" :{rest}" if rest else ""))
    else:
        send_raw(network, f"KICK {args}")


def cmd_mode(network, chat, args, buffer):
    if chat and chat.is_channel and (not args or args[0] in "+-"):
        send_raw(network, f"MODE {chat.name} {args}")
    else:
        send_raw(network, f"MODE {args}")


def cmd_invite(network, chat, args, buffer):
    words = args.split()
    if not words:
        return False
    if chat and chat.is_channel and len(words) == 1:
        send_raw(network, f"INVITE {words[0]} {chat.name}")
    else:
        send_raw(network, f"INVITE {args}")


def cmd_ctcp(network, chat, args, buffer):
    words = args.split()
    if len(words) < 2:
        return False
    nick, kind, *rest = words
    send_message(network, nick, "\x01" + " ".join([kind.upper()] + rest) + "\x01")


def passthrough(irc_command):
    def handler(network, chat, args, buffer):
        send_raw(network, f"{irc_command} {args}")
    return handler


IRC_COMMANDS = {
    "me": (cmd_me, "/me <action>"),
    "msg": (cmd_msg, "/msg <target> <text>"),
    "privmsg": (cmd_msg, "/msg <target> <text>"),
    "notice": (cmd_notice, "/notice <target> <text>"),
    "query": (cmd_query, "/query <nick> [text]"),
    "join": (cmd_join, "/join <#channel>[,#channel2] [key[,key2]]"),
    "part": (cmd_part, "/part [#channel] [reason]"),
    "topic": (cmd_topic, "/topic [#channel] [topic]"),
    "nick": (cmd_nick, "/nick <newnick>"),
    "away": (cmd_away, "/away [message]"),
    "quote": (cmd_quote, "/quote <raw irc line>"),
    "raw": (cmd_quote, "/raw <raw irc line>"),
    "kick": (cmd_kick, "/kick [#channel] <nick> [reason]"),
    "mode": (cmd_mode, "/mode [target] <modes>"),
    "invite": (cmd_invite, "/invite <nick> [#channel]"),
    "ctcp": (cmd_ctcp, "/ctcp <nick> <type> [args]"),
    "whois": (passthrough("WHOIS"), "/whois <nick>"),
    "who": (passthrough("WHO"), "/who <mask>"),
    "names": (passthrough("NAMES"), "/names <#channel>"),
    "list": (passthrough("LIST"), "/list [args]"),
}


def irc_command_cb(data, buffer, command):
    network, chat = context(buffer)
    if not network:
        return weechat.WEECHAT_RC_OK  # not ours, let WeeChat handle it

    name, _, args = command.partition(" ")
    if name[1:].lower() not in IRC_COMMANDS:
        return weechat.WEECHAT_RC_OK
    if not require_connection(buffer):
        return weechat.WEECHAT_RC_OK_EAT
    handler, usage = IRC_COMMANDS[name[1:].lower()]
    if handler(network, chat, args.strip(), buffer) is False:
        weechat.prnt(buffer, f"{weechat.prefix('error')}usage: {usage}")
    return weechat.WEECHAT_RC_OK_EAT


def unload_cb():
    stop_stream()
    return weechat.WEECHAT_RC_OK


HELP = """\
    connect: log in to the API, open buffers and start the event stream
 disconnect: detach WeeChat: stop the event stream and close the Injected buffers (your IRC
             connections stay up on Injected, use "net disconnect" to take a network off IRC)
  reconnect: disconnect and connect again, keeping the buffers open
     status: show the API and stream status and known networks
       list: list the networks on your Injected account
     attach: show a network in WeeChat: open its buffers and follow its events
     detach: stop showing a network in WeeChat and close its buffers (it stays connected on
             Injected; use "net disconnect" for that). Both change the 'networks' option, which
             is the list of networks to attach to when connecting (default: all of them)
    history: fetch the last <n> lines into the current buffer
        net: manage the networks on your Injected account (needs the 'manage' scope).
             <network> can be left out inside one of the network's buffers.
               add <name> <host>[/<port>] [options]   add a network and connect it
               set <network> <setting> <value>        change one setting
               set <network> -setting=value ...       change several at once
               show <network>                         show its settings
               del <network> -yes                     delete it (message history is kept)
               connect|disconnect|reconnect <network> take it on or off IRC
             Options for add and set: -tls -notls -insecure -autoconnect -noautoconnect -keepnick
             and -<setting>=<value> for any setting below (no spaces, use set for those).
             Settings: name host port tls insecure nick username realname password
               sasl_username sasl_password autoconnect keepnick
               autojoin (#a,#b) commands (raw lines separated by ;)
             Passwords are evaluated, so -password=${sec.data.mynet} keeps them out of your history.
             Changing host, port or TLS makes Injected forget the password, SASL login and
             commands, unless you set them again in the same command.

Examples:
  /injected detach efnet
  /set plugins.var.python.injected.networks "libera,oftc"
  /injected net add libera irc.libera.chat/6697 -nick=me -autojoin=#weechat,#libera
  /injected net set libera -sasl_username=me -sasl_password=${sec.data.libera}
  /injected net set libera realname My Real Name
  /injected net del libera -yes

Setup:
  1. In Injected, open user menu > Account settings > API tokens and create a token with the
     'read' and 'send' scopes (add 'manage' for /injected net ...)
  2. /secure set injected_token inj_pat_...
  3. /set plugins.var.python.injected.token "${sec.data.injected_token}"
  4. /injected connect

The script handles these commands in Injected buffers: """ + " ".join(f"/{c}" for c in IRC_COMMANDS) + """

Options: /fset plugins.var.python.injected"""


def main():
    if not weechat.register(SCRIPT_NAME, SCRIPT_AUTHOR, SCRIPT_VERSION, SCRIPT_LICENSE,
                            SCRIPT_DESC, "unload_cb", ""):
        return

    if int(weechat.info_get("version_number", "") or 0) < 0x04010000:
        say_error("WeeChat 4.1 or newer is required (for hook_url)")

    for name, (default, description) in OPTIONS.items():
        if not weechat.config_is_set_plugin(name):
            weechat.config_set_plugin(name, default)
        weechat.config_set_desc_plugin(name, f'{description} (default: "{default}")')

    weechat.hook_command(
        SCRIPT_NAME, "Use your Injected IRC networks",
        "connect || disconnect || reconnect || status || list || history [<n>]"
        " || attach <network> || detach [<network>]"
        " || net add <name> <host>[/<port>] [options]"
        " || net set|show|del|connect|disconnect|reconnect [<network>] ...",
        HELP,
        "connect || disconnect || reconnect || status || list || history"
        " || attach|detach %(injected_networks)"
        " || net add"
        " || net set %(injected_networks) %(injected_settings)"
        " || net show|del|connect|disconnect|reconnect %(injected_networks)",
        "injected_command_cb", "")
    weechat.hook_completion("injected_networks", "Injected networks", "complete_networks_cb", "")
    weechat.hook_completion("injected_settings", "Injected network settings", "complete_settings_cb", "")
    for name in IRC_COMMANDS:
        weechat.hook_command_run(f"/{name}", "irc_command_cb", "")
        weechat.hook_command_run(f"/{name} *", "irc_command_cb", "")
    weechat.hook_signal("buffer_switch", "buffer_switch_cb", "")
    weechat.hook_config(f"plugins.var.python.{SCRIPT_NAME}.networks", "networks_option_cb", "")

    if not get_token():
        say("no API token set yet, see /help injected")
    elif option_on("autoconnect"):
        connect()


if __name__ == "__main__":
    main()
