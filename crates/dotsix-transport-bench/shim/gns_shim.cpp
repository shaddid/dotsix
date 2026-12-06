// Minimal C shim over GameNetworkingSockets for the transport benchmark
// (DR-001: a small C++ shim wrapped by Rust). The C++ compiler owns every
// struct layout; Rust sees only integers, pointers, and byte buffers.

#include <steam/steamnetworkingsockets.h>
#include <steam/isteamnetworkingutils.h>

#include <cstdint>
#include <cstring>
#include <mutex>
#include <vector>

namespace {

struct StatusEvent {
    uint32_t conn;
    int32_t state;
};

std::mutex g_events_lock;
std::vector<StatusEvent> g_events;

void OnStatusChanged(SteamNetConnectionStatusChangedCallback_t *info) {
    std::lock_guard<std::mutex> lock(g_events_lock);
    g_events.push_back({info->m_hConn, static_cast<int32_t>(info->m_info.m_eState)});
}

bool ParseAddress(const char *text, SteamNetworkingIPAddr *address) {
    address->Clear();
    return address->ParseString(text);
}

}  // namespace

extern "C" {

// Initializes the library. Writes an error message into `error` on failure.
bool dsx_init(char *error, int error_len) {
    SteamNetworkingErrMsg message;
    if (!GameNetworkingSockets_Init(nullptr, message)) {
        if (error && error_len > 0) {
            std::strncpy(error, message, static_cast<size_t>(error_len) - 1);
            error[error_len - 1] = '\0';
        }
        return false;
    }
    ISteamNetworkingUtils *utils = SteamNetworkingUtils();
    utils->SetGlobalCallback_SteamNetConnectionStatusChanged(OnStatusChanged);
    // Sessions are encrypted with ephemeral keys but not authenticated: the
    // open-source library authenticates only with its own certificate system.
    utils->SetGlobalConfigValueInt32(k_ESteamNetworkingConfig_IP_AllowWithoutAuth, 1);
    return true;
}

void dsx_kill() { GameNetworkingSockets_Kill(); }

bool dsx_set_global_int(int32_t key, int32_t value) {
    return SteamNetworkingUtils()->SetGlobalConfigValueInt32(
        static_cast<ESteamNetworkingConfigValue>(key), value);
}

void dsx_run_callbacks() { SteamNetworkingSockets()->RunCallbacks(); }

// Copies up to `max` queued status changes; returns how many.
int32_t dsx_status_events(uint32_t *conns, int32_t *states, int32_t max) {
    std::lock_guard<std::mutex> lock(g_events_lock);
    int32_t count = 0;
    while (count < max && count < static_cast<int32_t>(g_events.size())) {
        conns[count] = g_events[count].conn;
        states[count] = g_events[count].state;
        ++count;
    }
    g_events.erase(g_events.begin(), g_events.begin() + count);
    return count;
}

// Listens on `address` ("ip:port"); returns the socket handle, 0 on failure,
// and the bound port in `port`.
uint32_t dsx_listen(const char *address, uint16_t *port) {
    SteamNetworkingIPAddr local;
    if (!ParseAddress(address, &local)) return 0;
    HSteamListenSocket socket = SteamNetworkingSockets()->CreateListenSocketIP(local, 0, nullptr);
    if (socket == k_HSteamListenSocket_Invalid) return 0;
    SteamNetworkingIPAddr bound;
    if (port && SteamNetworkingSockets()->GetListenSocketAddress(socket, &bound)) {
        *port = bound.m_port;
    }
    return socket;
}

uint32_t dsx_connect(const char *address) {
    SteamNetworkingIPAddr remote;
    if (!ParseAddress(address, &remote)) return 0;
    return SteamNetworkingSockets()->ConnectByIPAddress(remote, 0, nullptr);
}

bool dsx_accept(uint32_t conn) {
    return SteamNetworkingSockets()->AcceptConnection(conn) == k_EResultOK;
}

void dsx_close(uint32_t conn, bool linger) {
    SteamNetworkingSockets()->CloseConnection(conn, 0, nullptr, linger);
}

void dsx_close_listen(uint32_t socket) { SteamNetworkingSockets()->CloseListenSocket(socket); }

uint32_t dsx_poll_group() { return SteamNetworkingSockets()->CreatePollGroup(); }

bool dsx_set_poll_group(uint32_t conn, uint32_t group) {
    return SteamNetworkingSockets()->SetConnectionPollGroup(conn, group);
}

// Sends `count` messages in one call. `reliable[i]` selects the reliable
// channel. Each result is a message number (>= 0) or a negated EResult.
void dsx_send_batch(int32_t count, const uint32_t *conns, const uint8_t *const *data,
                    const uint32_t *lens, const uint8_t *reliable, int64 *results) {
    ISteamNetworkingUtils *utils = SteamNetworkingUtils();
    thread_local std::vector<SteamNetworkingMessage_t *> messages;
    messages.resize(static_cast<size_t>(count));
    for (int32_t i = 0; i < count; ++i) {
        SteamNetworkingMessage_t *message = utils->AllocateMessage(static_cast<int>(lens[i]));
        std::memcpy(message->m_pData, data[i], lens[i]);
        message->m_conn = conns[i];
        message->m_nFlags = reliable[i] ? k_nSteamNetworkingSend_ReliableNoNagle
                                        : k_nSteamNetworkingSend_UnreliableNoNagle;
        messages[static_cast<size_t>(i)] = message;
    }
    // Failed messages are freed by the library (1.6 API).
    SteamNetworkingSockets()->SendMessages(count, messages.data(), results, true);
}

// Receives up to `max` messages from `group`. The caller must release every
// handle with dsx_release; `data` stays valid until then.
int32_t dsx_receive(uint32_t group, void **handles, const uint8_t **data, uint32_t *lens,
                    uint32_t *conns, uint8_t *reliable, int32_t max) {
    thread_local std::vector<SteamNetworkingMessage_t *> messages;
    messages.resize(static_cast<size_t>(max));
    int32_t count = SteamNetworkingSockets()->ReceiveMessagesOnPollGroup(group, messages.data(), max);
    for (int32_t i = 0; i < count; ++i) {
        SteamNetworkingMessage_t *message = messages[static_cast<size_t>(i)];
        handles[i] = message;
        data[i] = static_cast<const uint8_t *>(message->m_pData);
        lens[i] = static_cast<uint32_t>(message->m_cbSize);
        conns[i] = message->m_conn;
        reliable[i] = (message->m_nFlags & k_nSteamNetworkingSend_Reliable) ? 1 : 0;
    }
    return count;
}

void dsx_release(void *handle) {
    static_cast<SteamNetworkingMessage_t *>(handle)->Release();
}

}  // extern "C"
