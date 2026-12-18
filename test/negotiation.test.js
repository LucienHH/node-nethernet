/* eslint-env mocha */
const assert = require('node:assert/strict')
const { Client, ErrorCode, Server, SignalStructure, SignalType } = require('nethernet')

class Peer {
  candidates = []
  setRemoteDescription () {}
  createAnswer () { return { sdp: 'answer' } }
  setLocalDescription (answer) { this.localDescription = answer }
  addIceCandidate ({ candidate }) { this.candidates.push(candidate) }
  close () {}
}

const offer = networkId => new SignalStructure(SignalType.ConnectRequest, 7n, 'offer', networkId)

describe('server negotiation', () => {
  let server
  function setup (options, PeerClass = Peer) {
    server = new Server(options)
    server.webrtc = { RTCPeerConnection: PeerClass }
  }
  afterEach(() => server?.close())

  for (const timeout of [0, -1]) {
    it(`honours answerGatherTimeoutMs=${timeout} during slow ICE gathering`, async () => {
      server = new Server({ answerGatherTimeoutMs: timeout })
      const client = new Client(1n, '127.0.0.1')
      const started = Promise.withResolvers()
      const finish = Promise.withResolvers()
      const Backend = server.webrtc.RTCPeerConnection
      server.webrtc = {
        RTCPeerConnection: class extends Backend {
          constructor (options) {
            super(options)
            const gather = this.secureManager.gatherCandidates.bind(this.secureManager)
            this.secureManager.gatherCandidates = async (...args) => {
              await gather(...args)
              started.resolve()
              await finish.promise
            }
          }
        }
      }
      const sent = []
      client.signalHandler = signal => {
        if (signal.type === SignalType.ConnectRequest) {
          return server.handleOffer(signal, reply => sent.push(reply.type))
        }
      }
      try {
        const offering = client.createOffer()
        await started.promise
        if (timeout === -1) {
          await new Promise(resolve => setTimeout(resolve, 550))
          assert.deepEqual(sent, [])
          finish.resolve()
        }
        await offering
        assert.equal(sent[0], SignalType.ConnectResponse)
        assert.ok(sent.includes(SignalType.CandidateAdd))
      } finally {
        finish.resolve()
        client.close()
      }
    })
  }

  it('limits pending peers and releases capacity on open and close', async () => {
    setup({ maxPendingConnections: 1 })
    const replies = []
    const respond = signal => replies.push(signal.data)
    const accepting = server.handleOffer(offer(1n), respond)
    await server.handleOffer(offer(2n), respond)
    await accepting
    await server.handleOffer(offer(2n), respond)
    const ignored = String(ErrorCode.IncomingConnectionIgnored)
    assert.deepEqual(replies, [ignored, 'answer', ignored])
    const first = server.getConnection(offer(1n))
    first.rtcConnection.connectionState = 'connected'
    for (const label of ['ReliableDataChannel', 'UnreliableDataChannel']) {
      first.rtcConnection.ondatachannel({ channel: { label, readyState: 'open', close () {} } })
    }
    await server.handleOffer(offer(2n), respond)
    server.getConnection(offer(2n)).close()
    await server.handleOffer(offer(3n), respond)
    assert.equal(server.connections.size, 2)
    assert.deepEqual(replies.slice(-2), ['answer', 'answer'])
  })

  it('expires a stalled offer and ignores late SDP completion', async () => {
    const remote = Promise.withResolvers()
    setup({ negotiationTimeoutMs: 20 }, class extends Peer {
      setRemoteDescription () { return remote.promise }
    })
    const replies = []
    await server.handleOffer(offer(1n), signal => replies.push(signal))
    assert.equal(server.connections.size, 0)
    assert.equal(server.acceptTimeouts.size, 0)
    remote.resolve()
    await new Promise(resolve => setImmediate(resolve))
    assert.deepEqual(replies.map(s => s.data), [String(ErrorCode.NegotiationTimeout)])
  })

  it('settles a stalled answer on shutdown even with timeouts disabled', async () => {
    setup({ negotiationTimeoutMs: 0 })
    const sending = Promise.withResolvers()
    const accepting = server.handleOffer(offer(1n), () => {
      sending.resolve()
      return new Promise(() => {})
    })
    await sending.promise
    server.close()
    await accepting
    assert.equal(server.connections.size, 0)
  })

  it('routes candidates and errors by network and connection ID', async () => {
    setup()
    await server.handleOffer(offer(1n), () => {})
    await server.handleOffer(offer(2n), () => {})
    const first = server.getConnection(offer(1n))
    const second = server.getConnection(offer(2n))
    assert.notEqual(first.address, second.address)
    await server.handleCandidate(new SignalStructure(SignalType.CandidateAdd, 7n, 'ice', 2n))
    assert.deepEqual(first.rtcConnection.candidates, [])
    assert.deepEqual(second.rtcConnection.candidates, ['ice'])
    server.handleConnectError(new SignalStructure(SignalType.ConnectError, 7n, '8', 2n))
    assert.equal(second.closed, true)
    assert.equal(first.closed, false)
  })
})
