const debug = require('debug')('nethernet')
const { CandidateQueue } = require('./signalling/candidates')

const MAX_MESSAGE_SIZE = 10_000
const CLOSE_DRAIN_MS = 500

class Connection {
  constructor (nethernet, address, rtcConnection) {
    this.nethernet = nethernet
    this.address = address
    this.connectionId = address
    this.rtcConnection = rtcConnection
    this.reliable = null
    this.unreliable = null
    this.promisedSegments = 0
    this.buf = null
    this.sendQueue = []
    this.remoteCandidates = new CandidateQueue()
    this.localCandidates = new CandidateQueue()
    this.earlyBytes = 0
    this.closed = false
  }

  setChannels (reliable, unreliable) {
    if (reliable) {
      this.reliable = reliable

      this.reliable.onmessage = (event) => {
        this.handleMessage(event.data)
      }

      this.reliable.onopen = () => {
        this.flushQueue()
        this.checkOpen?.()
      }

      this.reliable.onclose = () => {
        this.notifyClosed('disconnected')
      }

      this.reliable.onerror = () => {
        this.notifyClosed('disconnected')
      }
    }

    if (unreliable) {
      this.unreliable = unreliable
      this.unreliable.onopen = () => this.checkOpen?.()

      this.unreliable.onclose = () => {
        this.notifyClosed('disconnected')
      }

      this.unreliable.onerror = () => {
        this.notifyClosed('disconnected')
      }
    }
  }

  handleMessage (data) {
    if (this.closed) return
    if (!(data instanceof Buffer)) {
      data = Buffer.from(data)
    }

    if (data.length < 2) {
      throw new Error('Unexpected EOF')
    }

    const segments = data[0]
    debug(`handleMessage segments: ${segments}`)
    data = data.subarray(1)

    if (this.promisedSegments > 0 && this.promisedSegments - 1 !== segments) {
      throw new Error(`Invalid promised segments: expected ${this.promisedSegments - 1}, got ${segments}`)
    }

    if (this.earlyPackets && (this.earlyPackets.length >= 64 || this.earlyBytes + data.length > 256 * 1024)) {
      return this.close('earlypacketoverflow')
    }
    if (this.earlyPackets) this.earlyBytes += data.length
    this.promisedSegments = segments
    this.buf = this.buf ? Buffer.concat([this.buf, data]) : data

    if (this.promisedSegments > 0) {
      return
    }

    const packet = this.buf
    this.buf = null
    if (this.earlyPackets) this.earlyPackets.push(Buffer.from(packet))
    else this.nethernet.emit('encapsulated', packet, this.address)
  }

  send (data) {
    if (this.closed) throw new Error('Connection is closed')
    if (typeof data === 'string') {
      data = Buffer.from(data)
    }

    if (!this.reliable || this.reliable.readyState === 'connecting') {
      debug('Reliable channel not open, queuing message')
      this.sendQueue.push(data)
      return 0
    }

    if (this.reliable.readyState === 'closed' || this.reliable.readyState === 'closing') {
      debug('Reliable channel is not open', this.reliable?.readyState)
      throw new Error('Reliable channel is not open')
    }

    return this.sendNow(data)
  }

  sendNow (data) {
    let n = 0
    let segments = Math.ceil(data.length / MAX_MESSAGE_SIZE)

    for (let i = 0; i < data.length; i += MAX_MESSAGE_SIZE) {
      segments--
      const end = Math.min(i + MAX_MESSAGE_SIZE, data.length)
      const frag = data.subarray(i, end)
      const message = Buffer.concat([Buffer.from([segments]), frag])

      this.reliable.send(message)

      n += frag.length
    }

    if (segments !== 0) {
      throw new Error('Segments count did not reach 0 after sending all fragments')
    }

    return n
  }

  flushQueue () {
    while (this.sendQueue.length > 0) {
      const data = this.sendQueue.shift()
      this.sendNow(data)
    }
  }

  notifyClosed (reason = 'disconnected') {
    if (this.drainTimer) return this.closeTransport()
    this.finishClose(reason, false)
  }

  close (reason = 'closed') {
    this.finishClose(reason, true)
  }

  finishClose (reason, drain) {
    if (this.closed) return
    this.closed = true
    this.buf = null
    this.sendQueue.length = 0
    this.earlyPackets = null
    this.earlyBytes = 0
    this.remoteCandidates.clear()
    this.localCandidates.clear()

    if (drain && this.hasPendingData()) {
      const deadline = performance.now() + CLOSE_DRAIN_MS
      this.drainTimer = setInterval(() => {
        if (!this.hasPendingData() || performance.now() >= deadline) this.closeTransport()
      }, 10)
    } else {
      this.closeTransport()
    }
    this.nethernet.handleConnectionClosed?.(this, reason)
  }

  hasPendingData () {
    return this.reliable?.readyState === 'open' &&
      (this.reliable.bufferedAmount > 0 || this.rtcConnection?.hasPendingData)
  }

  closeTransport () {
    clearInterval(this.drainTimer)
    this.drainTimer = null
    if (this.reliable) {
      this.reliable.close()
    }
    if (this.unreliable) {
      this.unreliable.close()
    }
    if (this.rtcConnection) {
      this.rtcConnection.close()
    }
  }
}

module.exports = { Connection }
