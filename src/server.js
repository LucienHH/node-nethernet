const dgram = require('node:dgram')
const { EventEmitter } = require('node:events')
const { getWebRTC } = require('./webrtc')

const { Connection } = require('./connection')
const { ErrorCode, SignalStructure, SignalType } = require('./signalling/messages')

const { PACKET_TYPE, createSerializer, createDeserializer } = require('./transforms/serializer')

const { getRandomUint64, normalizeIceServers, validateIceServers } = require('./util')
const { createPacketData, prepareSecurePacket, processSecurePacket } = require('./signalling/lan')

const debug = require('debug')('nethernet')
const DEFAULT_ACCEPT_TIMEOUT_MS = 5_000

const EXPECTED_CHANNELS = {
  ReliableDataChannel: {
    ordered: true,
    maxRetransmits: null
  },
  UnreliableDataChannel: {
    ordered: false,
    maxRetransmits: 0
  }
}

function isExpectedDataChannel (channel) {
  return Object.hasOwn(EXPECTED_CHANNELS, channel.label)
}

function routeKey (signal) {
  return `${signal.networkId ?? ''}:${signal.connectionId}`
}

class Server extends EventEmitter {
  constructor (options = {}) {
    super()

    this.webrtc = getWebRTC(options.webrtcBackend)

    this.options = options

    this.networkId = options.networkId ?? getRandomUint64()
    this.credentials = normalizeIceServers(options.credentials ?? options.iceServers)
    this.acceptTimeoutMs = options.acceptTimeoutMs ?? DEFAULT_ACCEPT_TIMEOUT_MS
    this.negotiationTimeoutMs = options.negotiationTimeoutMs ?? 15_000
    if (options.answerGatherTimeoutMs !== undefined && (!Number.isInteger(options.answerGatherTimeoutMs) ||
      options.answerGatherTimeoutMs < -1 || options.answerGatherTimeoutMs > 2147483647)) {
      throw new RangeError('answerGatherTimeoutMs must be -1 or a non-negative timer duration')
    }
    this.maxPendingConnections = options.maxPendingConnections ?? 64
    if (!Number.isSafeInteger(this.maxPendingConnections) || this.maxPendingConnections < 1) {
      throw new RangeError('maxPendingConnections must be a positive integer')
    }
    this.pendingConnections = new Set()

    this.connections = new Map()
    this.routes = new Map()
    this.pendingCandidates = new Map()
    this.nextAddress = -1n
    this.acceptTimeouts = new Map()
    this._closed = false

    this.serializer = createSerializer()
    this.deserializer = createDeserializer()
  }

  getConnection (signal) {
    return this.routes.get(routeKey(signal))
  }

  handleConnectionClosed (connection, reason = 'disconnected') {
    if (this.connections.get(connection.address) !== connection) return
    this.clearAcceptTimeout(connection.address)
    this.pendingConnections.delete(connection)
    connection.finishNegotiation?.()
    this.connections.delete(connection.address)
    this.routes.delete(connection.routeKey)
    this.emit('closeConnection', connection.address, reason)
  }

  clearAcceptTimeout (connectionId) {
    const acceptTimeout = this.acceptTimeouts.get(connectionId)
    if (!acceptTimeout) {
      return
    }

    clearTimeout(acceptTimeout)
    this.acceptTimeouts.delete(connectionId)
  }

  armAcceptTimeout (connection, signal, respond) {
    this.clearAcceptTimeout(connection.address)

    if (this.acceptTimeoutMs <= 0) {
      return
    }

    const acceptTimeout = setTimeout(() => {
      this.acceptTimeouts.delete(connection.address)

      if (this.connections.get(connection.address) !== connection) {
        return
      }

      this.signalError(respond, signal, ErrorCode.NegotiationTimeoutWaitingForAccept)

      connection.close(`connecterror:${ErrorCode.NegotiationTimeoutWaitingForAccept}`)
    }, this.acceptTimeoutMs)

    this.acceptTimeouts.set(connection.address, acceptTimeout)
  }

  async signalError (respond, signal, code) {
    try {
      await respond(new SignalStructure(SignalType.ConnectError, signal.connectionId, String(code), signal.networkId))
    } catch (err) {
      debug('Failed to signal error:', err)
    }
  }

  takePendingCandidates (key) {
    const pending = this.pendingCandidates.get(key)
    if (!pending) return []
    clearTimeout(pending.timer)
    this.pendingCandidates.delete(key)
    return pending.candidates
  }

  handleConnectError (signal) {
    this.takePendingCandidates(routeKey(signal))
    this.getConnection(signal)?.close(`connecterror:${signal.data}`)
  }

  async handleCandidate (signal, respond) {
    if (this._closed) return
    const conn = this.getConnection(signal)
    const candidate = { candidate: signal.data, sdpMid: '0', sdpMLineIndex: 0 }
    if (!conn) {
      // UDP can reorder messages; external transports may still be verifying the offer.
      if (signal.data.length > 4096) return
      const key = routeKey(signal)
      let pending = this.pendingCandidates.get(key)
      if (!pending) {
        if (this.pendingCandidates.size >= 64) return
        const timer = setTimeout(() => this.pendingCandidates.delete(key), 5000)
        timer.unref()
        pending = { candidates: [], timer }
        this.pendingCandidates.set(key, pending)
      }
      if (pending.candidates.length < 64) pending.candidates.push(candidate)
      return
    }

    try {
      await conn.remoteCandidates.push(() => conn.rtcConnection.addIceCandidate(candidate))
    } catch (err) {
      if (conn.closed) return
      debug('Failed to add remote candidate:', err)
      conn.close('candidateaddfailed')
      if (respond) this.signalError(respond, signal, ErrorCode.CandidateAdd)
    }
  }

  async handleOffer (signal, respond, credentials = this.credentials) {
    if (this._closed || this.getConnection(signal)) return
    const key = routeKey(signal)
    const pending = this.takePendingCandidates(key)
    if (this.pendingConnections.size >= this.maxPendingConnections) {
      this.signalError(respond, signal, ErrorCode.IncomingConnectionIgnored)
      return
    }
    let rtcConnection
    try {
      const iceServers = validateIceServers(normalizeIceServers(credentials))
      rtcConnection = new this.webrtc.RTCPeerConnection({ iceServers, answerGatherTimeoutMs: this.options.answerGatherTimeoutMs })
    } catch (err) {
      debug('Failed to create RTCPeerConnection:', err)
      this.signalError(respond, signal, ErrorCode.FailedToCreatePeerConnection)
      return
    }

    // Wire IDs are unsigned and scoped to a sender. Keep local event addresses unique.
    const address = signal.connectionId < 0n || this.connections.has(signal.connectionId) ? this.nextAddress-- : signal.connectionId
    const connection = new Connection(this, address, rtcConnection)
    connection.connectionId = signal.connectionId
    connection.networkId = signal.networkId
    connection.routeKey = key
    for (const candidate of pending) {
      connection.remoteCandidates.push(() => rtcConnection.addIceCandidate(candidate))
    }
    connection.earlyPackets = []
    const registeredChannels = new Set()
    connection.opened = false

    const emitOpenConnection = () => {
      if (connection.closed || connection.opened || connection.reliable?.readyState !== 'open' || connection.unreliable?.readyState !== 'open') {
        return
      }

      if (rtcConnection.connectionState !== 'connected') {
        return
      }

      this.clearAcceptTimeout(connection.address)
      connection.opened = true
      this.pendingConnections.delete(connection)
      connection.finishNegotiation?.()
      this.emit('openConnection', connection)
      while (!connection.closed && connection.earlyPackets.length) {
        this.emit('encapsulated', connection.earlyPackets.shift(), connection.address)
      }
      connection.earlyPackets = null
      connection.earlyBytes = 0
    }

    connection.checkOpen = emitOpenConnection
    this.connections.set(address, connection)
    this.pendingConnections.add(connection)
    this.routes.set(connection.routeKey, connection)

    debug('Received offer', signal.connectionId)

    rtcConnection.onicecandidate = async (event) => {
      if (event.candidate && !connection.closed) {
        debug('Sending ICE candidate to client')
        const signalStruct = new SignalStructure(SignalType.CandidateAdd, signal.connectionId, event.candidate.candidate, signal.networkId)

        try {
          await connection.localCandidates.push(() => respond(signalStruct))
        } catch (err) {
          debug('Failed to signal candidate:', err)
          connection.close('signalingfailed')
        }
      }
    }

    rtcConnection.ondatachannel = (event) => {
      const channel = event.channel
      debug('Received data channel', channel.label)

      if (!isExpectedDataChannel(channel)) {
        debug('Invalid data channel opened', channel.label)
        this.signalError(respond, signal, ErrorCode.IncomingConnectionIgnored)
        connection.close('invaliddatachannel')
        return
      }

      if (registeredChannels.has(channel.label)) {
        debug('Duplicate data channel opened', channel.label)
        this.signalError(respond, signal, ErrorCode.IncomingConnectionIgnored)
        connection.close('duplicatedatachannel')
        return
      }

      channel.binaryType = 'arraybuffer'
      registeredChannels.add(channel.label)

      if (channel.label === 'ReliableDataChannel') connection.setChannels(channel)
      if (channel.label === 'UnreliableDataChannel') connection.setChannels(null, channel)

      emitOpenConnection()
    }

    rtcConnection.onconnectionstatechange = () => {
      const state = rtcConnection.connectionState
      debug('Server RTC state changed', state)
      if (state === 'connected') {
        emitOpenConnection()
      }
      if (state === 'closed' || state === 'disconnected' || state === 'failed') {
        connection.notifyClosed('disconnected')
      }
    }

    rtcConnection.oniceconnectionstatechange = () => {
      const state = rtcConnection.iceConnectionState
      debug('Server ICE state changed:', state)
      if (state === 'failed') {
        connection.notifyClosed('disconnected')
      }
    }

    // A backend or signalling callback may never settle, even after peer close.
    const finished = Promise.withResolvers()
    connection.finishNegotiation = finished.resolve
    if (this.negotiationTimeoutMs > 0) {
      connection.negotiationTimer = setTimeout(() => {
        this.signalError(respond, signal, ErrorCode.NegotiationTimeout)
        connection.close(`connecterror:${ErrorCode.NegotiationTimeout}`)
      }, this.negotiationTimeoutMs)
    }
    try {
      await Promise.race([this.negotiate(connection, signal, respond), finished.promise])
    } finally {
      clearTimeout(connection.negotiationTimer)
      connection.negotiationTimer = null
      connection.finishNegotiation = null
    }
  }

  async negotiate (connection, signal, respond) {
    const { rtcConnection } = connection
    try {
      const offer = { type: 'offer', sdp: signal.data }
      await rtcConnection.setRemoteDescription(offer)
      if (connection.closed) return
      debug('Set remote description (offer)')
    } catch (err) {
      debug('Failed to set remote description (offer):', err)
      if (connection.closed) return
      this.signalError(respond, signal, ErrorCode.FailedToSetRemoteDescription)
      connection.close('offerfailed')
      return
    }

    try {
      await connection.remoteCandidates.flush()
      if (connection.closed) return
    } catch (err) {
      if (connection.closed) return
      this.signalError(respond, signal, ErrorCode.CandidateAdd)
      connection.close('candidateaddfailed')
      return
    }

    let answer
    try {
      answer = await rtcConnection.createAnswer()
      if (connection.closed) return
    } catch (err) {
      debug('Failed to create answer:', err)
      if (connection.closed) return
      this.signalError(respond, signal, ErrorCode.FailedToCreateAnswer)
      connection.close('answerfailed')
      return
    }

    try {
      await rtcConnection.setLocalDescription(answer)
      if (connection.closed) return
      debug('Created and set local description (answer)')
    } catch (err) {
      debug('Failed to set local description (answer):', err)
      if (connection.closed) return
      this.signalError(respond, signal, ErrorCode.FailedToSetLocalDescription)
      connection.close('answerfailed')
      return
    }

    try {
      await respond(
        new SignalStructure(SignalType.ConnectResponse, signal.connectionId, rtcConnection.localDescription.sdp, signal.networkId)
      )
      if (connection.closed) return
      clearTimeout(connection.negotiationTimer)
      if (!connection.opened) this.armAcceptTimeout(connection, signal, respond)
      await connection.localCandidates.flush()
    } catch (err) {
      if (connection.closed) return
      debug('Failed to signal answer:', err)
      this.signalError(respond, signal, ErrorCode.SignalingFailedToSend)
      connection.close('signalingfailed')
    }
  }

  processPacket (buffer, rinfo) {
    try {
      const parsedPacket = processSecurePacket(buffer, this.deserializer)
      debug('Received packet', parsedPacket)

      switch (parsedPacket.name) {
        case 'discovery_request':
          this.handleRequest(rinfo)
          break
        case 'discovery_response':
          break
        case 'discovery_message':
          this.handleMessage(parsedPacket, rinfo)
          break
        default:
          throw new Error('Unknown packet type')
      }
    } catch (err) {
      debug('Dropping invalid discovery packet:', err)
    }
  }

  setAdvertisement (buffer) {
    this.advertisement = buffer
  }

  handleRequest (rinfo) {
    const data = this.advertisement

    if (!data) {
      throw new Error('Advertisement data not set yet')
    }

    const packetData = createPacketData('discovery_response', PACKET_TYPE.DISCOVERY_RESPONSE, this.networkId,
      {
        data: data.toString('hex')
      }
    )

    const packetToSend = prepareSecurePacket(this.serializer, packetData)
    this.socket.send(packetToSend, rinfo.port, rinfo.address)
  }

  handleMessage (packet, rinfo) {
    if (BigInt(packet.params.recipient_id).toString() !== this.networkId.toString()) {
      return
    }

    const data = packet.params.data
    debug('Received discovery message', data)
    if (data === 'Ping' || data === '') {
      return
    }

    const respond = (signal) => {
      const packetData = createPacketData('discovery_message', PACKET_TYPE.DISCOVERY_MESSAGE, this.networkId,
        {
          recipient_id: BigInt(signal.networkId),
          data: signal.toString()
        }
      )

      const packetToSend = prepareSecurePacket(this.serializer, packetData)
      this.socket.send(packetToSend, rinfo.port, rinfo.address)
    }

    const signal = SignalStructure.fromString(data)

    signal.networkId = packet.params.sender_id

    switch (signal.type) {
      case SignalType.ConnectRequest:
        this.handleOffer(signal, respond)
        break
      case SignalType.CandidateAdd:
        this.handleCandidate(signal, respond)
        break
      case SignalType.ConnectError:
        this.handleConnectError(signal)
        break
    }
  }

  async listen () {
    if (this._closed) throw new Error('Server is closed; create a new Server')
    this.socket = dgram.createSocket('udp4')

    this.socket.on('message', (buffer, rinfo) => {
      this.processPacket(buffer, rinfo)
    })

    await new Promise((resolve, reject) => {
      const failFn = e => reject(e)
      this.socket.once('error', failFn)
      this.socket.bind(7551, this.options.host ?? '0.0.0.0', () => {
        this.socket.removeListener('error', failFn)
        resolve(true)
      })
    })
  }

  close (reason) {
    debug('Closing server', reason)
    if (this._closed) return
    this._closed = true
    for (const pending of this.pendingCandidates.values()) clearTimeout(pending.timer)
    this.pendingCandidates.clear()
    for (const conn of this.connections.values()) {
      conn.close(reason)
    }
    const finish = () => {
      this.emit('close', reason)
      this.removeAllListeners()
    }
    if (!this.socket) return finish()
    this.socket.close(finish)
  }
}

module.exports = { Server }
