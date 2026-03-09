import streamDeck from '@elgato/streamdeck'
import EventEmitter from 'eventemitter3'
import { WebSocket } from 'ws'

export type FillImageMessage = {
	page: number | null
	bank: number | null
	keyIndex: number | undefined
	row: number | undefined
	column: number | undefined
} & ({ png: true; data: string } | { png: undefined; data: { data: number[] } })

export type CompanionKeyAction =
	| {
			// Coordinates based
			page: number | null // null means dynamic
			row: number
			column: number
	  }
	| {
			// Old specific button
			page: number
			bank: number
	  }
	| {
			// Old dynamic button
			keyIndex: number
	  }

export type CompanionRequestMessage =
	| {
			// Coordinates format
			page: number | null
			row: number
			column: number
	  }
	| {
			// Old format
			page: number
			bank: number
	  }

interface CompanionConnectionEvents {
	connected: []
	disconnect: []
	wrongversion: []
	fillImage: [data: FillImageMessage]
	clearAllKeys: []

	'version:result': [arg: { error?: string; version: number }]
	'new_device:result': [arg: { supportsPng?: boolean; supportsCoordinates?: boolean }]
}
export interface CompanionConnectionMessages {
	version: { version: 2 }
	new_device: string | { id: string; supportsPng?: boolean; supportsCoordinates?: boolean }

	keydown: CompanionKeyAction
	keyup: CompanionKeyAction
	rotate: CompanionKeyAction & { ticks: number }

	request_button: CompanionRequestMessage
	unrequest_button: CompanionRequestMessage
}

class CompanionConnection extends EventEmitter<CompanionConnectionEvents> {
	#websocket: WebSocket | undefined

	address: string
	port: number

	private connectTimeout: ReturnType<typeof setTimeout> | null = null
	private pingInterval: ReturnType<typeof setInterval> | null = null
	private pongReceived = false

	public isConnected = false
	public errorMessage: 'wrongversion' | null = null
	public supportsCoordinates = true // TODO - this doesn't make sense to reside here

	private remote_version: number | null = null

	constructor(address?: string, port?: number) {
		super()

		this.address = address || '127.0.0.1'
		this.port = port || 28492

		this.isConnected = false

		/* this.timer = */ setInterval(() => {
			// Only reconnect if there's no socket at all, or the socket is fully closed
			// Avoid calling connect() while a previous attempt is still in CONNECTING state
			if (!this.#websocket || this.#websocket.readyState === WebSocket.CLOSED) {
				console.log('Not connected?')
				streamDeck.logger.info('Not connected, trying to reconnect')
				this.connect()
			}
		}, 5000)
	}

	setAddress(address: string): void {
		let oldAddress = this.address

		if (address !== this.address) {
			streamDeck.logger.info(`Setting address from ${oldAddress} to ${address}`)

			this.address = address
		}
	}

	setPort(port: number): void {
		let oldPort = this.port

		if (port !== this.port) {
			streamDeck.logger.info(`Setting port from ${oldPort} to ${port}`)

			this.port = port
		}
	}

	private startHeartbeat(): void {
		this.stopHeartbeat()
		this.pongReceived = true

		this.pingInterval = setInterval(() => {
			if (!this.pongReceived) {
				streamDeck.logger.info('Pong not received, terminating connection')
				console.log('[COMPANION] Heartbeat timeout, terminating websocket')
				this.#websocket?.terminate()
				return
			}

			this.pongReceived = false
			try {
				this.#websocket?.ping()
			} catch (e) {
				streamDeck.logger.warn('Error sending ping', e)
			}
		}, 15000)
	}

	private stopHeartbeat(): void {
		if (this.pingInterval) {
			clearInterval(this.pingInterval)
			this.pingInterval = null
		}
	}

	apiCommand<T extends keyof CompanionConnectionMessages>(command: T, args: CompanionConnectionMessages[T]) {
		if (this.#websocket && this.#websocket.readyState == 1) {
			const sendStr = JSON.stringify({ command: command, arguments: args })
			streamDeck.logger.debug(`send: ${sendStr}`)
			this.#websocket.send(sendStr)
		} else {
			console.warn('Could not send ' + command + ' when not connected')
		}
	}

	connect() {
		console.log('cc: connect')
		streamDeck.logger.info('Connecting to Companion Instance at', this.address, this.port)
		let websocket: WebSocket

		// Clean up timers from any previous connection before opening a new one
		this.stopHeartbeat()
		if (this.connectTimeout) {
			clearTimeout(this.connectTimeout)
			this.connectTimeout = null
		}

		try {
			if (this.#websocket !== undefined) {
				streamDeck.logger.debug('Closing existing websocket')
				// Use terminate() for immediate cleanup without waiting for close handshake
				this.#websocket.terminate()
			}
		} catch (e) {
			console.warn('Error closing websocket', e)
		} finally {
			this.#websocket = undefined
		}

		websocket = this.#websocket = new WebSocket('ws://' + this.address + ':' + this.port)

		// Abort connection attempt if it doesn't connect within 10 seconds
		this.connectTimeout = setTimeout(() => {
			if (!this.isConnected) {
				streamDeck.logger.info('Connection timeout, aborting')
				console.log('[COMPANION] Connection timeout after 10s, terminating')
				websocket.terminate()
			}
		}, 10000)

		websocket.onopen = () => {
			// Ignore if this socket was replaced by a newer connect() call
			if (this.#websocket !== websocket) {
				websocket.terminate()
				return
			}

			// Websocket is connected
			console.log('[COMPANION]***** WEBSOCKET CONNECTED ****')
			streamDeck.logger.debug('Websocket connected')
			if (this.connectTimeout) {
				clearTimeout(this.connectTimeout)
				this.connectTimeout = null
			}
			this.isConnected = true

			websocket.on('pong', () => {
				this.pongReceived = true
			})
			this.startHeartbeat()

			this.removeAllListeners('version:result')
			this.apiCommand('version', { version: 2 })
			this.once('version:result', (args) => {
				if (args.error) {
					console.warn('Error connecting: ', args)
					return
				}
				this.remote_version = args.version
				console.log('Version result:', args)

				if (this.remote_version === 1) {
					console.log('old version')
					this.errorMessage = 'wrongversion'
					this.emit('wrongversion')
					websocket.close()
				} else {
					console.log('connected')
					this.errorMessage = null
					this.emit('connected')
				}
			})
		}

		websocket.onerror = (evt) => {
			// @ts-ignore
			console.warn('WEBSOCKET ERROR', evt, evt.data)
			streamDeck.logger.debug('[COMPANION]***** WEBSOCKET ERROR ****', evt)
		}

		websocket.onclose = (evt) => {
			// Websocket is closed
			console.log('[COMPANION]***** WEBSOCKET CLOSED **** reason:', evt.code)
			streamDeck.logger.debug('Websocket closed', evt.code)

			// Ignore close events from a socket that has already been replaced
			// by a new connect() call — the new connection owns the state now.
			if (this.#websocket !== websocket) {
				return
			}

			if (this.connectTimeout) {
				clearTimeout(this.connectTimeout)
				this.connectTimeout = null
			}
			this.stopHeartbeat()
			this.#websocket = undefined
			this.isConnected = false
			this.errorMessage = null
			this.emit('disconnect')
		}

		websocket.onmessage = (evt) => {
			// Ignore messages from a stale socket that hasn't closed yet.
			// Without this, a lingering old connection (e.g. during the close()
			// handshake on wrongversion) could emit a stale version:result that
			// interferes with the new connection's handshake.
			if (this.#websocket !== websocket) {
				return
			}

			streamDeck.logger.trace(`receive ${evt.data}`)
			if (evt.data) {
				try {
					const data = JSON.parse(evt.data.toString())
					if (data.response !== undefined) {
						this.emit(`${data.response}:result` as any, data.arguments)
						console.log('Emitting response: ' + data.response)
					} else {
						this.emit(data.command, data.arguments)
					}
				} catch (e) {
					streamDeck.logger.warn(`Cannot parse wsapi packet: ${evt.data}`, e)
				}
			}
			//console.log("Got message: ", evt);
		}
	}
}

//export { CompanionConnection }
export const connection = new CompanionConnection()
