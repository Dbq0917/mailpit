<script>
import CommonMixins from "../mixins/CommonMixins";
import { Toast } from "bootstrap";
import { mailbox } from "../stores/mailbox";
import { pagination } from "../stores/pagination";

export default {
	mixins: [CommonMixins],

	// global event bus to handle message status changes
	inject: ["eventBus"],

	data() {
		return {
			pagination,
			mailbox,
			toastMessage: false,
			socketURI: false,
			socketLastConnection: 0, // timestamp to track reconnection times & avoid reloading mailbox on short disconnections
			socketBreaks: 0, // to track sockets that continually connect & disconnect, reset every 15s
			pauseNotifications: false, // prevent spamming
			version: false,
			clientErrors: [], // errors received via websocket
			lastSeq: 0, // sequence number of the last mutation event applied to this tab
			resyncing: false, // a reconnect catch-up request is in flight
		};
	},

	mounted() {
		const d = document.getElementById("app");
		if (d) {
			this.version = d.dataset.version;
		}

		const proto = location.protocol === "https:" ? "wss" : "ws";
		this.socketURI = proto + "://" + document.location.host + this.resolve(`/api/events`);

		this.socketBreakReset();
		this.connect();

		mailbox.notificationsSupported =
			window.isSecureContext && "Notification" in window && Notification.permission !== "denied";
		mailbox.notificationsEnabled = mailbox.notificationsSupported && Notification.permission === "granted";

		this.errorNotificationCron();
	},

	methods: {
		// websocket connect
		connect() {
			const ws = new WebSocket(this.socketURI);
			ws.onmessage = (e) => {
				let response;
				try {
					response = JSON.parse(e.data);
				} catch {
					return;
				}

				// Non-mutation events (stats/error) echo the current sequence and
				// are passed through untouched. Mutation events are numbered and
				// go through applyEvent, which dedupes by sequence and triggers a
				// catch-up when a gap is detected.
				if (this.isMutation(response.Type)) {
					this.applyEvent(response);
					return;
				}

				if (response.Type === "stats" && response.Data) {
					// refresh mailbox stats
					mailbox.total = response.Data.Total;
					mailbox.unread = response.Data.Unread;

					// detect version updated, refresh is needed
					if (this.version !== response.Data.Version) {
						location.reload();
					}
				} else if (response.Type === "error") {
					// broadcast for components
					this.addClientError(response.Data);
				}
			};

			ws.onopen = () => {
				mailbox.connected = true;
				this.socketLastConnection = Date.now();
				// On every (re)connection, reconcile against the server. A fresh
				// tab starts at sequence 0 and gets an empty replay; a tab whose
				// socket dropped replays only what it missed, without reloading
				// the whole mailbox.
				this.catchUp(this.lastSeq);
			};

			ws.onclose = () => {
				if (this.socketLastConnection === 0) {
					// connection failed immediately after connecting to Mailpit implies proxy websockets aren't configured
					console.log("Unable to connect to websocket, disabling websocket support");
					return;
				}

				if (mailbox.connected) {
					// count disconnections
					this.socketBreaks++;
				}

				// set disconnected state
				mailbox.connected = false;

				if (this.socketBreaks > 3) {
					// give up after > 3 successful socket connections & disconnections within a 15 second window,
					// something is not working right on their end, see issue #319
					console.log("Unstable websocket connection, disabling websocket support");
					return;
				}
				setTimeout(() => {
					this.connect(); // reconnect
				}, 1000);
			};

			ws.onerror = function () {
				ws.close();
			};
		},

		// Mutation events are the ones which change mailbox contents and consume a
		// server-side sequence number.
		isMutation(type) {
			return ["new", "update", "delete", "truncate", "prune"].includes(type);
		},

		// applyEvent handles one mutation frame, whether it arrived live or via a
		// reconnect replay. It dedupes by sequence and kicks off a catch-up when
		// the sequence jumps (events were missed while the socket was down).
		applyEvent(event) {
			const seq = typeof event.Seq === "number" ? event.Seq : 0;

			if (seq > 0 && seq <= this.lastSeq) {
				// already applied via an earlier frame or replay
				return;
			}

			if (seq > this.lastSeq + 1 && !this.resyncing) {
				this.catchUp(this.lastSeq);
			}

			switch (event.Type) {
				case "new":
					this.handleNewMessage(event.Data);
					break;
				case "delete":
					this.applyDelete(event.Data);
					break;
				case "update":
					this.applyUpdate(event.Data);
					break;
				case "truncate":
					this.eventBus.emit("truncate");
					break;
				case "prune":
					// background auto-pruning carries no ID list, so the view
					// must reload; user deletions use batched "delete" frames
					window.scrollInPlace = true;
					mailbox.refresh = true;
					window.setTimeout(() => {
						mailbox.refresh = false;
					}, 500);
					this.eventBus.emit("prune");
					break;
				default:
					break;
			}

			this.advanceSeq(seq);
		},

		// handleNewMessage adds the message to the live list, keeps the tag list
		// complete and fires the optional browser notification.
		handleNewMessage(data) {
			if (!data) {
				return;
			}

			this.eventBus.emit("new", data);

			for (const i in data.Tags) {
				if (
					mailbox.tags.findIndex((e) => {
						return e.toLowerCase() === data.Tags[i].toLowerCase();
					}) < 0
				) {
					mailbox.tags.push(data.Tags[i]);
					mailbox.tags.sort((a, b) => {
						return a.toLowerCase().localeCompare(b.toLowerCase());
					});
				}
			}

			// send notifications
			if (!this.pauseNotifications) {
				this.pauseNotifications = true;
				const from = data.From !== null ? data.From.Address : "[unknown]";
				const subject = String(data.Subject ?? "").substring(0, 100);
				this.browserNotify("New mail from: " + from, subject, data.ID);
				this.setMessageToast(data);
				// delay notifications by 2s
				window.setTimeout(() => {
					this.pauseNotifications = false;
				}, 2000);
			}
		},

		advanceSeq(seq) {
			if (typeof seq === "number" && seq > this.lastSeq) {
				this.lastSeq = seq;
			}
		},

		// apply a batched deletion frame ({IDs: [...]}) one ID at a time so the
		// existing per-message view handlers stay unchanged
		applyDelete(data) {
			const ids = Array.isArray(data?.IDs) ? data.IDs : data?.ID ? [data.ID] : [];
			ids.forEach((id) => this.eventBus.emit("delete", { ID: id }));
		},

		// apply an update frame ({Updates: [...]}) entry by entry
		applyUpdate(data) {
			const updates = Array.isArray(data?.Updates) ? data.Updates : data?.ID ? [data] : [];
			updates.forEach((entry) => this.eventBus.emit("update", entry));
		},

		// catchUp fetches mutation events published after the given sequence and
		// replays them in order. When the gap has aged out of the server's replay
		// buffer the tab does a single full refresh instead of guessing.
		catchUp(afterSeq) {
			if (this.resyncing) {
				return;
			}
			this.resyncing = true;

			this.resyncEvents(afterSeq)
				.then((response) => {
					const result = response.data;

					if (result.FullResync) {
						// the missed events are no longer available server-side
						mailbox.refresh = true;
						window.setTimeout(() => {
							mailbox.refresh = false;
						}, 500);
						this.lastSeq = result.LatestSeq;
						return;
					}

					(result.Events || []).forEach((event) => {
						// applyEvent dedupes by sequence and orders the work
						this.applyEvent(event);
					});

					this.advanceSeq(result.LatestSeq);
				})
				.catch(() => {
					// leave lastSeq untouched: the next reconnect retries the catch-up
				})
				.then(() => {
					this.resyncing = false;
				});
		},

		socketBreakReset() {
			window.setTimeout(() => {
				this.socketBreaks = 0;
				this.socketBreakReset();
			}, 15000);
		},

		browserNotify(title, message, messageID) {
			if (!("Notification" in window)) {
				return;
			}

			if (Notification.permission === "granted") {
				const options = {
					body: message,
					icon: this.resolve("/notification.png"),
				};

				const notification = new Notification(title, options);
				// Do not call event.preventDefault() here: it cancels the browser's native focus of this tab,
				// which is the only way Firefox will off to raise the window and select the tab. window.focus()
				// is a fallback for browsers that do not focus the tab by default (eg: Chrome).
				notification.onclick = () => {
					window.focus();
					this.$router.push("/view/" + messageID);
					notification.close();
				};
			}
		},

		setMessageToast(m) {
			// don't display if browser notifications are enabled, or a toast is already displayed
			if (mailbox.notificationsEnabled || this.toastMessage) {
				return;
			}

			this.toastMessage = m;

			const el = document.getElementById("messageToast");
			if (el) {
				el.addEventListener("hidden.bs.toast", () => {
					this.toastMessage = false;
				});

				Toast.getOrCreateInstance(el).show();
			}
		},

		closeToast() {
			const el = document.getElementById("messageToast");
			if (el) {
				Toast.getOrCreateInstance(el).hide();
			}
		},

		addClientError(d) {
			d.expire = Date.now() + 5000; // expire after 5s
			this.clientErrors.push(d);
		},

		errorNotificationCron() {
			window.setTimeout(() => {
				this.clientErrors.forEach((err, idx) => {
					if (err.expire < Date.now()) {
						this.clientErrors.splice(idx, 1);
					}
				});
				this.errorNotificationCron();
			}, 1000);
		},
	},
};
</script>

<template>
	<div class="toast-container position-fixed bottom-0 end-0 p-3">
		<div
			v-for="(error, i) in clientErrors"
			:key="'error_' + i"
			class="toast show"
			role="alert"
			aria-live="assertive"
			aria-atomic="true"
		>
			<div class="toast-header">
				<svg
					class="bd-placeholder-img rounded me-2"
					width="20"
					height="20"
					xmlns="http://www.w3.org/2000/svg"
					aria-hidden="true"
					preserveAspectRatio="xMidYMid slice"
					focusable="false"
				>
					<rect width="100%" height="100%" :fill="error.Level === 'warning' ? '#ffc107' : '#dc3545'"></rect>
				</svg>
				<strong class="me-auto">{{ error.Type }}</strong>
				<small class="text-body-secondary">{{ error.IP }}</small>
				<button type="button" class="btn-close" data-bs-dismiss="toast" aria-label="Close"></button>
			</div>
			<div class="toast-body">
				{{ error.Message }}
			</div>
		</div>

		<div id="messageToast" class="toast" role="alert" aria-live="assertive" aria-atomic="true">
			<div v-if="toastMessage" class="toast-header">
				<i class="bi bi-envelope-exclamation-fill me-2"></i>
				<strong class="me-auto">
					<RouterLink :to="'/view/' + toastMessage.ID" @click="closeToast">New message</RouterLink>
				</strong>
				<button type="button" class="btn-close" data-bs-dismiss="toast" aria-label="Close"></button>
			</div>

			<div class="toast-body">
				<div>
					<RouterLink
						:to="'/view/' + toastMessage.ID"
						class="d-block text-truncate text-body-secondary"
						@click="closeToast"
					>
						<template v-if="toastMessage.Subject !== ''">{{ toastMessage.Subject }}</template>
						<template v-else> [ no subject ] </template>
					</RouterLink>
				</div>
			</div>
		</div>
	</div>
</template>
