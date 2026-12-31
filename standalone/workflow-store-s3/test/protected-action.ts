// Receiver contract/client reused from the bounded compatibility experiment.
export interface Receipt { key: string; applied: number }
export interface Receiver {
  lookup(key: string): Promise<Receipt | undefined>
  apply(key: string): Promise<Receipt>
}
export function httpReceiver(endpoint: string): Receiver {
  async function request(key: string, method: 'GET' | 'PUT') {
    const response = await fetch(`${endpoint}/${encodeURIComponent(key)}`, { method })
    if (method === 'GET' && response.status === 404) return undefined
    if (!response.ok) throw new Error(`Receiver HTTP ${response.status}`)
    const value: unknown = await response.json()
    if (!value || typeof value !== 'object' || !('key' in value) || value.key !== key ||
        !('applied' in value) || typeof value.applied !== 'number') throw new Error('Invalid receipt')
    return { key: value.key, applied: value.applied }
  }
  return {
    lookup: key => request(key, 'GET'),
    async apply(key) {
      const receipt = await request(key, 'PUT')
      if (!receipt) throw new Error('Missing apply receipt')
      return receipt
    },
  }
}
