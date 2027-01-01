/**
 * The first item that doesn't set the same fields as the first one, with what
 * only one of the two sets, or `undefined`. The order of the fields is ignored.
 */
export function findFieldMismatch(
  fieldsOfItems: readonly (readonly string[])[],
): { items: [number, number]; fields: string[] } | undefined {
  const first = new Set(fieldsOfItems[0])

  for (const [index, fields] of fieldsOfItems.entries()) {
    const own = new Set(fields)
    const difference = [...first.symmetricDifference(own)]
    if (difference.length) return { items: [0, index], fields: difference }
  }

  return undefined
}

if (import.meta.vitest) {
  const { describe, it, expect } = import.meta.vitest

  describe('findFieldMismatch', () => {
    it('finds a field the first item lacks', () => {
      expect(findFieldMismatch([['a'], ['a'], ['a', 'b']])).toEqual({
        items: [0, 2],
        fields: ['b'],
      })
    })

    it('finds a field only the first item sets', () => {
      expect(findFieldMismatch([['a', 'b'], ['a']])).toEqual({
        items: [0, 1],
        fields: ['b'],
      })
    })

    it('ignores the order of the fields', () => {
      expect(
        findFieldMismatch([
          ['a', 'b'],
          ['b', 'a'],
        ]),
      ).toBeUndefined()
    })

    it('has nothing to compare in an empty batch or a single item', () => {
      expect(findFieldMismatch([])).toBeUndefined()
      expect(findFieldMismatch([['a']])).toBeUndefined()
    })
  })
}
