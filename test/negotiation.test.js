/* eslint-env mocha */
const assert = require('node:assert/strict')
const { ErrorCode, Server, SignalStructure, SignalType } = require('nethernet')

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
  afterEach(() => server.close())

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
