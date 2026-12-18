// Hold trickled candidates until the matching SDP has been applied or sent.
// Keep draining in arrival order even when delivery itself is asynchronous.
class CandidateQueue {
  constructor () {
    this.pending = []
    this.ready = false
    this.draining = false
  }

  push (deliver) {
    if (this.pending.length >= 128) throw new Error('Too many pending ICE candidates')
    this.pending.push(deliver)
    if (this.ready) return this.flush()
  }

  async flush () {
    this.ready = true
    if (this.draining) return
    this.draining = true
    try {
      while (this.pending.length) await this.pending.shift()()
    } finally {
      this.draining = false
    }
  }

  clear () {
    this.pending.length = 0
  }
}

module.exports = { CandidateQueue }
