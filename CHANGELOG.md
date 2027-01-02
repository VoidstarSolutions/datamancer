# Changelog

All notable changes to this project will be documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.13.0](https://github.com/VoidstarSolutions/datamancer/compare/v0.12.0...v0.13.0) - 2027-01-02

### Added

- *(datamancer)* [**breaking**] a provider declares its own credential type
- *(provider)* a provider can be keyed by one API key
- *(daemon)* answer credential, config and mode calls within the stated bound
- *(datamancer-provider)* Mode reads its wire name back
- *(datamancer-provider)* credentials that read a newer launcher's fields and never quote a secret
- *(datamancer-provider)* a secret that redacts, clears and compares in constant time
- *(datamancer-provider)* a crate for the credential wire, with the provider id and mode
- *(ws)* [**breaking**] a WebSocket connection is a session of the daemon's connection machine
- *(client)* [**breaking**] a judged key may have no public id
- *(client)* [**breaking**] the WebSocket client times its link, its calls and its connect
- *(client)* [**breaking**] a slow event reader costs a gap, not the connection's replies
- *(daemon,client)* [**breaking**] a session's data plane is an argument of hello
- *(client)* a feed carries a subscription across links
- *(client)* a feed, end to end, with an example
- *(client)* Ensure names each link's client by its attempt
- *(client)* a feed keeps a link and its wanted pairs subscribed
- *(client)* what each pair of a feed reads
- *(client)* a feed's wanted set and what each verdict does to it
- *(client)* a feed's policy and its backoff
- *(client)* [**breaking**] how Ensure starts a daemon is one value, and may be none
- *(client)* [**breaking**] Ensure and AdminHandle take the place of AppHandle
- *(client)* Ensure finds or spawns a daemon as a Connect, with an AdminHandle in its link
- *(client)* a link is obtained through Connect
- *(daemon)* check and provision any brokerage's key

### Fixed

- *(datamancer)* what Alpaca does not have is not an error
- *(datamancer)* an Alpaca REST call says when its key was rejected
- *(credentials)* an unreadable entry locks out no other key
- *(client,daemon)* a refusal sent before the ping is written is read
- *(client)* a control endpoint no daemon can open up ends the connect
- *(client)* an I/O fault is retried unless it stands until something changes
- *(client)* a wss URL is dialed, and refused only where no TLS is built in
- *(client,daemon)* a socket path no daemon can bind ends the connect
- *(client)* a ping the daemon refuses ends the connect with the refusal
- *(datamancerd)* the unix control socket waits after a failed accept

### Other

- two single-key tests check what they name
- *(datamancer)* [**breaking**] key-check results belong to no one provider
- a WebSocket connection is a session of the daemon
- release v0.12.0
- one credential type, the provider crate's
- [**breaking**] one ProviderCredentials, the provider crate's
- *(client)* [**breaking**] the control vocabulary's module is protocol::control
- a feed across a link
- *(daemon)* a feed backfills across a daemon restart
- a feed
- *(client)* wait for the closed flag after a hang-up
- obtaining a link with Connect, Attach and Ensure
- credentials of different shapes
- *(daemon)* a brokerage describes its own key

## [0.12.0](https://github.com/VoidstarSolutions/datamancer/compare/v0.11.1...v0.12.0) - 2026-12-30

### Added

- *(datamancer)* withdraw a queued command
- *(datamancer)* [**breaking**] open a Session with a LiveScope
- *(datamancer)* [**breaking**] read a bounded range with Datamancer::query, whose stream yields results
- *(datamancer-transport-iceoryx2)* a reader that takes nothing for the stall limit is given up on
- *(datamancerd)* [**breaking**] the daemon takes provider keys only from its store
- *(datamancer-core)* [**breaking**] health keeps one stream per pair, and the snapshot spells its connection state in snake case
- *(datamancer-core)* [**breaking**] one wire table per code, and the shared-memory transport reads its kind codes from core
- *(datamancer-core)* the provider owns whether its key stands rejected
- *(datamancer-core)* [**breaking**] a subscription's close reports an outcome, not an error
- *(core)* one predicate for a fault
- *(core)* count fan-out loss and tell a seed-waiting joiner its gaps
- *(core)* [**breaking**] a provider's errors are health notices, not stream controls
- [**breaking**] wire version 6, subprotocol datamancer.v4 and health schema 5
- *(core)* [**breaking**] controls take no seq
- *(datamancer)* owe each subscription its gap, end and state in one order
- [**breaking**] keep one state per subscription and send it first
- *(core)* [**breaking**] add subscription state, down causes and wire code tables
- *(core)* [**breaking**] providers send ProviderEvent; the session builds every MarketEvent
- *(datamancer)* [**breaking**] the Alpaca key's secret is a Secret
- *(datamancerd)* set-credentials refuses a key no check would send, and boot leaves one out
- *(datamancer)* [**breaking**] a watched credential source learns which key the stream refused
- *(alpaca)* a read-only key check against the trading host
- *(core)* health reports the daemon's live/paper switch
- *(datamancer)* a provider's refusal for good is told apart from a fault
- *(core)* [**breaking**] a subscribe's refusals say which they are
- *(datamancer-core)* [**breaking**] list a provider's symbols, not instruments
- *(core)* [**breaking**] an instrument is its provider and canonical symbol; asset class is catalog metadata
- *(core)* [**breaking**] ProviderId is built only through its checks
- *(datamancer)* [**breaking**] storage and the symbol table store core's text
- *(core)* [**breaking**] asset class, event kind and bar interval serialize as their text
- [**breaking**] configs, errors and GapSpan are non-exhaustive, with constructors
- *(datamancer)* Yahoo demo provider serving delayed daily bars
- *(datamancer)* re-export the text forms' error types
- [**breaking**] carry data notes once per provider in the instrument catalog
- *(core)* [**breaking**] say whether a pair's data is real-time, delayed or frozen
- *(client)* [**breaking**] name futures contracts as an asset class
- *(core)* ProviderHealth compares itself but for times
- *(core)* Timestamp::MIN and Timestamp::MAX hold its range
- *(core)* a checked text form for provider ids
- *(core)* text forms for kinds, intervals and asset classes
- *(core)* exact decimal text for prices and quantities
- *(daemon)* answer credential, config and mode calls within the stated bound
- *(datamancer-provider)* Mode reads its wire name back
- *(datamancer-provider)* credentials that read a newer launcher's fields and never quote a secret
- *(datamancer-provider)* a secret that redacts, clears and compares in constant time
- *(datamancer-provider)* a crate for the credential wire, with the provider id and mode
- *(transport,daemon)* [**breaking**] remove the host-global health service
- *(daemon,client)* [**breaking**] a control connection that says hello is the session
- *(datamancer-transport-iceoryx2)* [**breaking**] a closed stream says how many held samples it strands
- *(client)* [**breaking**] every refusal states its verdict
- *(daemon,client)* [**breaking**] a launcher starts the daemon hosted and provisions it
- *(client)* [**breaking**] watch_health on every client, ending with its session
- *(client,daemon)* [**breaking**] a session can watch the daemon's health
- *(client)* [**breaking**] a failed query's stream ends with the daemon's refusal
- *(client)* a query-end push
- *(client)* [**breaking**] one client shared by many tasks
- *(client)* [**breaking**] every call has a limit, and a dropped one leaves nothing held
- *(client)* [**breaking**] the link has a status, and a closed connection its own error
- *(daemon)* answer every actor request and lookup within the stated bound
- *(daemon)* beat on every session
- *(client)* [**breaking**] a beat push and the timed_out code
- *(client)* [**breaking**] check-credentials and provider-status on the control wire
- [**breaking**] set-mode, and the daemon keeps, serves and reports the live/paper switch
- *(datamancerd)* [**breaking**] clear-credentials withdraws the key from the running provider
- *(daemon)* tell a session how each of its queries ended
- *(datamancerd)* serve provider-status
- *(datamancerd)* serve check-credentials
- *(datamancerd)* the brokerage table
- *(datamancerd)* a hosted start is refused until it is available

### Fixed

- *(datamancer)* bound a client's opens in flight
- *(datamancer)* cancel an open with its subscribe, and end opens at close
- *(datamancer)* queue a pair's commands behind its open
- *(datamancer)* validate a subscribe on the client's loop and open it off the loop
- *(datamancer)* admit a live subscribe without waiting
- *(datamancer)* each store stamps its schema with its tables and refuses a file it does not own
- *(datamancer-transport-ws)* [**breaking**] a sink still full after its wait fails, so a refusal always means publish again
- *(datamancer)* a symbol of the wrong shape is refused naming the shape and the provider
- *(datamancer)* a Yahoo round ends at its first silent fetch, or its second once answered
- *(datamancer)* health follows a refused re-subscribe, and provisioned credentials clear a rejection
- *(datamancer)* a refused connect retries twice before it waits for new credentials
- *(datamancer)* the hub bounds every upstream call, and a silent server reads as a dead link
- *(datamancer)* [**breaking**] the hub's backoff starts over only once a link has held
- *(datamancer)* a refused close ends its route, and every pair leaves the venue one way
- *(datamancer)* a provider that stops ends its subscriptions, and an ended backfill stops fetching
- *(datamancer)* every end reaches the stream; a queued backfill reads as waiting
- *(datamancer)* an owed state goes out before a later gap
- *(datamancer)* a failed fetch reports its loss once, at one time
- *(datamancer)* a provider that panics in an open fails the open
- [**breaking**] tell every loss of a subscription's data with a Gap
- *(datamancer)* the hub reconciles the pairs it holds at the venue
- *(datamancer)* a key check bounds the cleaning of a refusal
- *(datamancer)* an Alpaca event whose time a Timestamp cannot hold is dropped, not stamped 0
- *(datamancer)* a Yahoo dot symbol is refused at once, even during a rate limit
- *(datamancer)* a Yahoo symbol is served only in Yahoo's own spelling
- *(datamancer)* an Alpaca symbol with a lowercase letter is refused
- *(datamancer)* [**breaking**] Alpaca requests take a symbol of the feed's own shape
- *(alpaca)* move to oxidized_alpaca 0.0.12
- *(core)* a malformed instrument is refused under its own name
- *(datamancerd)* [**breaking**] an unreadable stored key lets no environment pair in, and a mode that cannot be kept answers config
- *(datamancer-credentials)* a non-UTF-8 DATAMANCER_CREDENTIALS_FILE is used, not ignored
- *(datamancerd)* [**breaking**] the transport boot id counts nanoseconds
- *(datamancer-transport-iceoryx2)* a closing session is told after every sample held before it
- *(datamancerd)* [**breaking**] a WebSocket handshake is bounded, and a connection holds its slot until its writer ends
- *(datamancer-transport-ws)* [**breaking**] an event frame is read only through EventFrame::decode
- *(client)* a refused provision does not quote a malformed brokerage name
- *(client)* a query stream gives up on an end the daemon never tells
- *(client)* a socket error behind the server's Close is the server's close
- *(client)* [**breaking**] a closed or dropped client's stream delivers its tail
- *(daemon)* say a write that ended without a result may have been made
- *(datamancerd)* the control socket is owner-only from bind, and a request line is bounded
- *(client)* [**breaking**] Judged is non-exhaustive; the daemon's check answer is not a verdict
- *(datamancerd)* [**breaking**] a web save from an old view of the config is refused
- *(datamancer-client)* shutdown_daemon succeeds when a shutdown is already under way
- *(client)* order the control close before the next shm poll
- *(client)* iceoryx2 streams end when the control connection closes
- *(daemon)* an unsubscribe failed by its session's close answers session_closed
- *(daemon)* a query starts once its open-query reply is written
- *(daemon)* build on Windows; a test reads a reset as the end
- *(datamancerd)* refuse an open-client with more initial subscriptions than a session queues
- *(datamancerd)* follow the client's concurrent subscribe opens
- *(datamancerd)* build on Windows again
- *(datamancerd)* a client whose pump fails is torn down, and a query whose reader stops ends
- *(datamancerd)* a client opened with subscriptions waits for its consumer before publishing
- *(datamancerd)* a web save's same-origin check reads every Origin and Host
- *(datamancerd)* a config write runs to the end once started
- *(datamancerd)* an array is not a config object
- *(datamancerd)* a config parse error says whether the file is TOML
- *(datamancerd)* a config reply's restart flag is the one its own request computed
- *(datamancerd)* a config leaves the daemon only redacted
- *(datamancerd)* a config parse error holds where it failed, never the file's text
- *(datamancerd)* a shutdown's reply is written before the drain starts
- *(daemon)* close a drained client's connection after its sink flush

### Other

- a bounded range is a query, and a failed one says so
- say what a client's stream is told when a subscribe is accepted
- build every crate's docs, run every hermetic suite on each PR and the credential and WebSocket suites nightly, and match the docs to the code
- tests capture logs through one race-free helper and read typed provider settings
- *(datamancer)* one ring for the seam, and none for a replay nobody reads
- *(datamancer)* name provider types by their role, one control slot per class
- state the owed order and the retake rule once
- *(datamancer)* hold the retake record in shapes that cannot go stale
- describe one state per subscription and the loss rule
- document the provider event contract and the acknowledgement after every connect
- poll once with now_or_never, not a zero timeout
- one credential type, the provider crate's
- nine crates, the provider crate named, and health judged without a stale schema number
- *(core)* a bar's source_ts is the start of its period, as its provider places it
- *(yahoo)* the dot-symbol test matches the Unaskable variant
- *(yahoo)* the spelling guard's comment keeps only its reason
- *(yahoo)* the instrument-type helper keeps its own doc line
- *(datamancer)* rewrap the README's Yahoo paragraph
- one spelling and the provider-symbol identity
- *(datamancer)* [**breaking**] provider ids lose their last text spelling
- *(core)* [**breaking**] a provider is named once, by ProviderId, in errors and controls
- *(client)* [**breaking**] specs hold core types; the Cfg mirrors are gone
- *(yahoo)* the provider's tests run on a pinned clock
- *(datamancer)* the Yahoo demo provider
- *(datamancer)* control and clock helpers move to the runtime
- *(providers)* Disconnected owns the whole wait, the backoff too
- *(providers)* Disconnected owns the wait on its credentials
- *(providers)* what a credentials change does to a park and to a backoff
- *(providers)* a park on missing credentials goes on once the sender goes
- *(providers)* say on Disconnected what a gone credentials sender does
- [**breaking**] one ProviderCredentials, the provider crate's
- *(core)* derive the shared tuple's Debug
- *(core)* derive Instrument's serde as transparent
- *(core)* Instrument shares its contents
- *(core)* check decimal parsing against a reference reading
- how health reaches a session
- the same-host control connection is a session
- how a query's end reaches its reader
- *(client)* one function for the end a failed read is
- *(client)* accept how each platform reports a broken WebSocket connection
- deadlines, the beat and the link
- check-credentials and provider-status
- *(client)* [**breaking**] a config op's applied scope is a value, not text
- *(datamancerd)* sort each control request once, behind one owner gate
- *(daemon)* the provision wire and hosted start
- *(datamancerd)* the scripted provider's close never waits on a full sink
- *(datamancerd)* the shared test helpers build on Windows again
- *(datamancerd)* the settings-page check builds only with the web UI
- *(datamancerd)* the control socket's config errors reach clients through client_message
- *(datamancerd)* every feature set lints clean
- *(datamancerd)* the owner's ops reach their own handlers
- *(datamancerd)* every e2e shutdown must end in a clean exit
- *(datamancerd)* pin the health schema at 4 and import ProviderId where it is used
- *(daemon)* say what the stream-ending e2e tests show
- *(daemon)* build the slow-publish sink off Windows only
- *(daemon)* run the iceoryx2 pump drain tests off Windows only
- *(datamancerd)* one helper for the expected Alpaca settings
- *(datamancerd)* infer the section type in set_from_json
- *(datamancerd)* import the provider entry list in config.rs
- *(datamancerd)* ConfigHub::apply no longer explains send_replace
- *(datamancerd)* a provider section needs only to deserialize
- *(datamancerd)* the env fallback account defaults to None
- *(datamancerd)* the built provider follows the hub's settings watch
- *(datamancerd)* the config hub and runtime iterate the provider entries
- *(datamancerd)* one list of provider entries for config validation and ids
- *(datamancerd)* the ws_consumer example prints a pair's data state

## [0.11.1](https://github.com/VoidstarSolutions/datamancer/compare/v0.11.0...v0.11.1) - 2026-11-27

### Fixed

- *(providers)* answer a hub close with the removal it resends
- *(session)* log an unsubscribe or close the provider refuses at teardown
- *(storage)* add a turso read helper that drains before decoding

### Other

- *(clippy)* disallow raw turso queries outside query_rows
- *(storage)* route every turso read through query_rows

## [0.11.0](https://github.com/VoidstarSolutions/datamancer/compare/v0.10.0...v0.11.0) - 2026-11-24

### Added

- export LIVE_TURN_LIMIT and say what a pair's turn waits for
- *(providers)* log the crypto stream's connect attempt
- *(core)* name the subscription a subscription error is about
- *(core)* [**breaking**] give a provider error an identity
- *(datamancer)* queue a session command without waiting
- *(core)* report a provider's history and live surfaces apart
- *(client)* [**breaking**] let a subscription opt out of the latest-value seed
- *(core)* [**breaking**] admit a subscription only where its provider can serve it
- *(datamancer)* limit how many client backfills fetch at once
- *(daemon)* [**breaking**] limit how far back a client's backfill may start
- *(client)* [**breaking**] honor scope live_backfill on subscribe
- *(alpaca)* [**breaking**] name the REST feed on historical fetches
- *(transport)* [**breaking**] typed service names replace the string helpers
- *(transport)* [**breaking**] scope iceoryx2 data services by service_prefix
- *(daemon)* add a scripted provider and hermetic e2e tests
- *(datamancerd)* read IOX2_LOG_LEVEL in its own boot step
- *(datamancerd)* honour IOX2_LOG_LEVEL for the iceoryx2 logger

### Fixed

- *(session)* let a blocked provider go before waiting on its unsubscribe
- *(providers)* route each session by its handle, from the routes still listening
- *(providers)* back off a credential park whose sender goes away
- *(providers)* let a subscribe that applies the set reset the backoff
- *(providers)* count a rotation that landed before its sender went
- *(providers)* tell a disable from its connection, reset once applied
- *(providers)* three hub races: ladder, silent disable, dead sender
- *(providers)* let a backing-off hub hear a disable too
- *(providers)* apply an unsubscribe while the hub is disconnected
- *(providers)* let a parked hub hear a disable
- *(providers)* park on a re-subscribe refused as a rejected credential
- *(providers)* respawn a hub whose task has ended
- *(providers)* park the crypto stream on a rejected credential mid-stream
- *(providers)* answer a rejected-credential subscribe as unauthenticated
- *(client)* bound the subscription errors a stalled referrer is owed
- *(datamancer)* take a backfill limit past the semaphore's maximum as the maximum
- *(datamancer)* finish a pair's unsubscribe before its next subscribe
- *(datamancer)* look again when the session in a pair's slot has torn down
- *(session)* [**breaking**] pin a backfill's live edge at the provider's ack
- *(datamancer)* [**breaking**] keep a client answering while its stream is full
- *(datamancer)* [**breaking**] pace a backfill to its consumers
- *(session)* leave a real seq hole where the seam ring evicted
- *(alpaca)* share one stream connection across live sessions
- *(alpaca)* stream from the production data host on paper
- *(transport)* [**breaking**] report the end of a stream on poll's Ok side
- *(daemon)* [**breaking**] hold a query until its client attaches
- *(transport)* [**breaking**] names derive only from a typed boot-scoped prefix
- *(transport)* SystemInFlux is not a stale service
- *(datamancerd)* [**breaking**] boot-scoped service names and a typed stale error
- *(daemon)* share one cache catalog read among waiting snapshots
- *(client)* send no cancel after an attach finds the query dropped
- *(client)* gate the raw control round-trip on the app feature
- *(daemon)* [**breaking**] keep the actor answering while a subscribe connects
- *(daemon)* compute the exit deadline without overflow
- *(daemon)* take a snapshot off the actor, one catalog read at a time
- *(daemon)* gate the open-client helpers off Windows
- *(datamancerd)* reject an empty service_prefix before the boot id

### Other

- bring the docs up to date with what v0.11.0 ships
- state ordering per (instrument, kind) pair across the workspace
- fix broken and redundant rustdoc links
- *(providers)* end every connection in one place
- *(providers)* point the Alpaca docs at the one classifier
- *(providers)* one watch reader for the REST rebuild guard
- *(providers)* share the Alpaca classifier and symbol lists
- *(providers)* the classifier on its impl, the docs pointing at it
- *(providers)* what the routes last heard; Classify on the failure
- *(providers)* let a disconnected state say what ends its wait
- *(providers)* one wake match, a delay to sleep, when it resets
- *(providers)* one kind classification, watches held by the hub
- *(providers)* read a watch in one place, spell an empty one once
- *(providers)* one read type, and the slot owns its connector
- *(providers)* one broadcast, end_route and idle loop for the hub
- *(providers)* read a source with its watch, name the hub's waits
- *(providers)* keep the hub generic, the codes in the classifier
- *(providers)* one failure handler for the hub's connections
- *(providers)* insert and remove on the subscription set
- *(providers)* shrink the hub's Connector to what differs
- *(providers)* say a refused subscribe does not park the hub
- *(providers)* say when the stock stream parks on a rejected credential
- *(providers)* run the crypto stream on the generic hub
- *(providers)* move the stock streaming hub into a generic hub module
- *(providers)* give the Alpaca hubs' route commands one tested home
- *(core)* [**breaking**] build ProviderSurfaces one named surface at a time
- *(transport)* the sink owns the wait for a subscriber
- *(transport)* comment cleanup after the typed-names review
- *(client)* add a runnable backfill tape example
- *(daemon)* say what a killed subscriber costs, and drop the restated wait
- *(daemon)* dropping a query entry cancels it
- *(daemon)* guard every ws_e2e daemon, fail early without paper creds
- *(daemon)* pin every spawned test daemon's credential store
- *(datamancerd)* a query's bars reach a data-plane subscriber
- *(datamancerd)* trim the boot-scoped prefix docs to the type
- *(datamancerd)* share one daemon guard between the e2e suites
- *(datamancerd)* stop e2e daemons gracefully before the next spawn

## [0.10.0](https://github.com/VoidstarSolutions/datamancer/compare/v0.9.0...v0.10.0) - 2026-10-10

### Added

- *(core)* [**breaking**] judge health on evidence in HealthView schema 3
- *(client)* expose queries on the AppHandle facade
- *(client)* cancel the daemon-side fetch when a query stream drops
- *(client)* add Client::query and cancel_query with a WS stub
- [**breaking**] add open-query, cancel-query and list-queries control frames
- *(client)* add QuerySpec, QueryId and query error codes
- *(daemon)* cancel, list and reap historical queries
- *(daemon)* serve open-query on its own data-plane channel
- *(daemon)* add max_queries and query_persistence config

### Fixed

- *(core)* judge stream staleness on its own disconnects only
- *(core)* classify a deliberate provider disable as Disabled
- *(core)* report rejected or missing credentials ahead of Idle
- *(datamancer)* derive provider connection state from its streams
- *(datamancer)* release a torn-down substream's connection count
- *(datamancer)* keep the latest-value seed out of live stats
- *(datamancer)* unfiltered instrument catalog skips disabled providers
- *(deps)* iceoryx2 0.10 for RUSTSEC-2026-0294
- *(client)* exit the shm poll thread when the consumer is gone
- *(client)* tear the daemon session down when a client is dropped
- *(daemon)* drop QUERY_REAP_GRACE, it starves the 2-query cap
- *(daemon)* close query sessions so cancellation aborts the provider fetch
- *(daemon)* close the query session on every path that abandons it
- *(daemon)* stop the query pump at SessionClosing so queries self-reap
- *(daemon)* gate Windows-unused query imports/fns, extract and test open-query validation
- *(datamancerd)* ws_consumer exits on a rejected subscribe instead of hanging

### Other

- *(core)* [**breaking**] name the quiet threshold and AwaitingData
- correct the README set against the shipped surface
- *(alpaca)* remove the dead AlpacaLiveHandle.active mirror
- *(claude)* track the iceoryx2 0.10.0 pin in the two lockstep notes
- *(client,daemon)* correct the query-failure contract to match the iceoryx2 data plane
- *(client)* own the control connection in a task behind an unbounded channel
- apply preflight rulings R1-R3 to the historical-query plan
- ship license texts for the declared MIT OR Apache-2.0
- *(datamancerd)* unique service_prefix per spawned e2e daemon
- *(datamancerd)* make client_transport_e2e bootable on Windows
- *(daemon)* correct the query cancellation contract
- *(daemon)* serialize the e2e suite and kill the daemon on panic
- *(daemon)* prune cancelled ids from a connection's teardown state
- *(daemon)* end-to-end historical query coverage and operator docs
- Merge pull request #58 from VoidstarSolutions/release-plz-2026-08-27T01-14-55Z
- Merge branch 'main' into docs/ws-consumer-example
- *(datamancerd)* ws_consumer example Windows live-bring-up walkthrough

## [0.9.0](https://github.com/VoidstarSolutions/datamancer/compare/v0.8.0...v0.9.0) - 2026-08-27

### Added

- *(winsec)* Windows token/handle identity & integrity readers
- *(winsec)* new crate with pure integrity-level classifier
- *(windows)* boot datamancerd WS-only (skip the iceoryx2 node)
- *(windows)* hybrid AppHandle — WS-loopback data + health plane
- *(windows)* [**breaking**] health-push over WS (watch-health)
- *(windows)* standalone PipeControlClient for the hybrid admin plane
- *(windows)* add integrity_rejected control code
- *(windows)* named-pipe control transport with owner-DACL same-user auth
- *(windows)* daemon rejects non-Medium control clients in-band
- *(windows)* daemon refuses to start at non-Medium integrity
- *(windows)* [server].allow_any_integrity override flag

### Fixed

- *(winsec)* capture the Win32 error before CloseHandle in token/integrity reads
- *(winsec)* satisfy pinned clippy on Windows — # Errors docs + ptr-deref allow
- *(winsec)* guard 0-count integrity SID; gate winsec dep on iceoryx2
- *(windows)* align winsec dep requirement to workspace 0.8.0
- *(windows)* align winsec dependency version to workspace 0.7.0 after rebase
- *(windows)* address PR #37 review — owner SID stamp, resilient accept loop
- *(datamancerd)* reject zero ws channel_depth/max_connections; checked timestamp math
- *(windows)* boot the CI smoke daemon at any integrity
- *(windows)* assert same-process client integrity equals own, not Medium
- *(windows)* read allow_any_integrity before build_runtime consumes config
- *(windows)* clear error for a non-pipe control-socket name (review #1)
- *(windows)* daemon integrity message covers the lowered case too

### Other

- *(windows)* document Medium-integrity enforcement; winsec crate; bump 0.6.0
- *(windows)* review-readiness — reject zero diag interval; doc hygiene
- *(windows)* robustify integrity assertions + add winsec/win_pipe CI coverage
- *(windows)* client win_pipe on datamancer-winsec; restore forbid(unsafe_code)
- *(windows)* record the Phase 3 EXT-1 unsafe exception in baseline docs
- *(datamancerd)* cover the unprivileged control-gate deny arm; run the pipe round-trip test in CI
- *(windows)* config-service admin-plane e2e over the named pipe (Phase 5/B3)
- *(windows)* daemon win_control sources identity from datamancer-winsec

## [0.8.0](https://github.com/VoidstarSolutions/datamancer/compare/v0.7.0...v0.8.0) - 2026-07-19

### Added

- [**breaking**] split Provider::supports into live and history surfaces

### Fixed

- *(alpaca)* wire historical quotes through fetch_history
- *(datamancerd)* update client_transport_e2e for the kinds split
- *(examples)* declare only the surfaces each example provider implements

## [0.7.0](https://github.com/VoidstarSolutions/datamancer/compare/v0.6.0...v0.7.0) - 2026-07-19

### Added

- *(core)* add InstrumentCapabilities, OrderType, TimeInForce
- *(core)* InstrumentEntry + optional capabilities on InstrumentInfo
- *(core)* list_instruments returns InstrumentEntry; add Provider::capabilities
- *(datamancer)* fold inline capabilities into catalog; add instrument_capabilities
- *(alpaca)* populate InstrumentCapabilities from /v2/assets
- *(client)* capabilities op wire types (uds + ws)
- capabilities control op (client trait, transports, daemon dispatch)

### Fixed

- surface failing symbol on capabilities op; docs + ws reply test (review follow-ups)
- provider stamps authoritative asset class on capabilities; correct crypto policy
- gate fractional caps on fractionable; eligibility-filter capability lookups

## [0.6.0](https://github.com/VoidstarSolutions/datamancer/compare/v0.5.0...v0.6.0) - 2026-07-18

### Added

- *(windows)* Phase 1 cleanups + open-sourcing spec consolidation
- *(windows)* client app compiles on Windows (named-pipe control + detached spawn)
- *(windows)* daemon compiles on Windows (real lock+signals, fail-closed control stub)
- *(core)* add provided Provider::latest() for live seed
- seed pure-live subscriptions with provider latest value
- *(alpaca)* implement Provider::latest via stock snapshot
- *(alpaca-crypto)* implement Provider::latest via crypto snapshot

### Fixed

- pin documented Windows control-socket path in test
- *(windows)* address review — defer admin-socket fallback, fence lang
- *(windows)* audit cleanup -- fail-closed pipe, byte-exact logs, native CI guard
- *(windows)* address CodeRabbit review on #35
- *(alpaca)* seed stock latest() from the configured stream feed

### Other

- add native Windows support design spec
- record iceoryx2 Windows spike result and transport decision
- *(windows)* complete the credential-backend name contract
- bump oxidized_alpaca 0.0.9 -> 0.0.10 for PDT changes
- design for live latest-value seed on pure-live subscriptions
- implementation plan for live latest-value seed
- soften seed-vs-connect-control ordering claim (final review)
- address live-latest-seed review findings

## [0.5.0] - 2026-07-07

Baseline release: the workspace version unification that introduced release
automation. Everything before it predates this changelog.
