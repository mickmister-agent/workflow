// Experiment only. The base adapter's own public API supplies generation fencing
// and a durable inbox. No engine internals or forked runtime are imported here.
export function claimScoped(base: any, options = { poisonOnStorageFailure: false }) {
  let claim: { runId: string; owner: string; generation: number } | undefined
  let poisoned: unknown
  const calls: string[] = []
  const guarded = async (name: string, args: any) => {
    if (poisoned) throw poisoned
    if (!claim) throw new Error('No claim in this drive')
    const runId = args.runId ?? args.state?.runId
    if (runId !== claim.runId) throw new Error('Wrong run for this drive')
    try {
      calls.push(name)
      return await base[name]({ ...args, fence: { owner: claim.owner, generation: claim.generation } })
    } catch (error) {
      // Fail closed before core can turn a failed checkpoint into a terminal
      // workflow error. Do not retry a callback or invent a result.
      if (options.poisonOnStorageFailure) poisoned = error
      throw error
    }
  }
  return {
    ...base,
    calls,
    assertHealthy() { if (poisoned) throw poisoned },
    async claimRun(args: any) {
      if (claim) throw new Error('One successful claim per adapter instance')
      const result = await base.claimRun(args)
      if (result.kind === 'claimed') claim = {
        runId: args.runId, owner: args.leaseOwner,
        generation: result.run.lease.generation,
      }
      return result
    },
    saveRunState: (args: any) => guarded('saveRunState', args),
    appendEvents: (args: any) => guarded('appendEvents', args),
    scheduleTimer: (args: any) => guarded('scheduleTimer', args),
    heartbeatRunLease(args: any) {
      if (!claim || poisoned) return Promise.reject(poisoned ?? new Error('No claim'))
      return base.heartbeatRunLease({ ...args, leaseGeneration: claim.generation })
    },
    releaseRunLease(args: any) {
      if (!claim) return Promise.resolve()
      return base.releaseRunLease({ ...args, leaseGeneration: claim.generation })
    },
    // Upstream sweep preclaims multiple runs and then claims again. This small
    // wrapper is deliberately NOT a sweep implementation.
    claimStaleRuns: () => Promise.reject(new Error('Use one explicit drive per run')),
  }
}
