import { describe, expect, test } from 'vitest'
import { D2 } from '../../src/d2.js'
import { MultiSet } from '../../src/multiset.js'
import {
  avg,
  count,
  groupBy,
  max,
  median,
  min,
  mode,
  sum,
} from '../../src/operators/groupBy.js'
import { innerJoin, map, output } from '../../src/operators/index.js'

describe(`Operators`, () => {
  describe(`GroupBy operation`, () => {
    test(`with no aggregate`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        amount: number
      }>()
      let latestMessage: any = null

      input.pipe(
        groupBy((data) => ({ category: data.category })),
        output((message) => {
          latestMessage = message
        }),
      )

      graph.finalize()

      // Initial data
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 10 }, 1],
          [{ category: `A`, amount: 20 }, 1],
          [{ category: `B`, amount: 30 }, 1],
        ]),
      )
      graph.run()

      // Verify we have the latest message
      expect(latestMessage).not.toBeNull()

      const result = latestMessage.getInner()

      const expectedResult = [
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
            },
          ],
          1,
        ],
        [
          [
            `{"category":"B"}`,
            {
              category: `B`,
            },
          ],
          1,
        ],
      ]

      expect(result).toEqual(expectedResult)
    })

    test(`with single sum aggregate`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        amount: number
      }>()
      let latestMessage: any = null

      input.pipe(
        groupBy((data) => ({ category: data.category }), {
          total: sum((data) => data.amount),
        }),
        output((message) => {
          latestMessage = message
        }),
      )

      graph.finalize()

      // Initial data
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 10 }, 1],
          [{ category: `A`, amount: 20 }, 1],
          [{ category: `B`, amount: 30 }, 1],
        ]),
      )
      graph.run()

      // Verify we have the latest message
      expect(latestMessage).not.toBeNull()

      const result = latestMessage.getInner()

      const expectedResult = [
        [
          [
            `{"category":"A"}`,
            {
              total: 30,
              category: `A`,
            },
          ],
          1,
        ],
        [
          [
            `{"category":"B"}`,
            {
              total: 30,
              category: `B`,
            },
          ],
          1,
        ],
      ]

      expect(result).toEqual(expectedResult)
    })

    test(`with sum and count aggregates`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        region: string
        amount: number
      }>()
      let latestMessage: any = null
      const messages: Array<MultiSet<any>> = []

      input.pipe(
        groupBy(
          (data) => ({
            category: data.category,
            region: data.region,
          }),
          {
            total: sum((data) => data.amount),
            count: count(),
          },
        ),
        output((message) => {
          latestMessage = message
          messages.push(message)
        }),
      )

      graph.finalize()

      // Initial data
      input.sendData(
        new MultiSet([
          [{ category: `A`, region: `East`, amount: 10 }, 1],
          [{ category: `A`, region: `East`, amount: 20 }, 1],
          [{ category: `A`, region: `West`, amount: 30 }, 1],
          [{ category: `B`, region: `East`, amount: 40 }, 1],
        ]),
      )
      graph.run()

      // Verify we have the latest message
      expect(latestMessage).not.toBeNull()

      const expectedResult = [
        [
          [
            `{"category":"A","region":"East"}`,
            {
              total: 30,
              count: 2,
              category: `A`,
              region: `East`,
            },
          ],
          1,
        ],
        [
          [
            `{"category":"A","region":"West"}`,
            {
              total: 30,
              count: 1,
              category: `A`,
              region: `West`,
            },
          ],
          1,
        ],
        [
          [
            `{"category":"B","region":"East"}`,
            {
              total: 40,
              count: 1,
              category: `B`,
              region: `East`,
            },
          ],
          1,
        ],
      ]

      expect(latestMessage.getInner()).toEqual(expectedResult)

      // --- Add a new record ---
      input.sendData(
        new MultiSet([
          [{ category: `A`, region: `East`, amount: 15 }, 1],
          [{ category: `B`, region: `West`, amount: 25 }, 1],
        ]),
      )

      graph.run()

      const expectedAddResult = [
        [
          [
            `{"category":"A","region":"East"}`,
            {
              category: `A`,
              region: `East`,
              total: 30,
              count: 2,
            },
          ],
          -1,
        ],
        [
          [
            `{"category":"A","region":"East"}`,
            {
              category: `A`,
              region: `East`,
              total: 45,
              count: 3,
            },
          ],
          1,
        ],
        [
          [
            `{"category":"B","region":"West"}`,
            {
              category: `B`,
              region: `West`,
              total: 25,
              count: 1,
            },
          ],
          1,
        ],
      ]

      expect(latestMessage.getInner()).toEqual(expectedAddResult)

      // --- Delete a record ---
      input.sendData(
        new MultiSet([
          [{ category: `A`, region: `East`, amount: 20 }, -1], // Remove one of the A/East records
        ]),
      )
      graph.run()

      const expectedDeleteResult = [
        [
          [
            `{"category":"A","region":"East"}`,
            {
              category: `A`,
              region: `East`,
              total: 45,
              count: 3,
            },
          ],
          -1,
        ],
        [
          [
            `{"category":"A","region":"East"}`,
            {
              category: `A`,
              region: `East`,
              total: 25,
              count: 2,
            },
          ],
          1,
        ],
      ]

      expect(latestMessage.getInner()).toEqual(expectedDeleteResult)
    })

    test(`with count (only not-null values)`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        amount: number | null
      }>()
      let latestMessage: any = null
      const messages: Array<MultiSet<any>> = []

      input.pipe(
        groupBy(
          (data) => ({
            category: data.category,
          }),
          {
            countNotNull: count((data) => data.amount),
            count: count(),
          },
        ),
        output((message) => {
          latestMessage = message
          messages.push(message)
        }),
      )

      graph.finalize()

      // Initial data
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 10 }, 1],
          [{ category: `B`, amount: 10 }, 1],
          [{ category: `A`, amount: null }, 1],
          [{ category: `B`, amount: null }, 1],
        ]),
      )

      graph.run()

      // Verify we have the latest message
      expect(latestMessage).not.toBeNull()

      const expectedResult = [
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              countNotNull: 1,
              count: 2,
            },
          ],
          1,
        ],
        [
          [
            `{"category":"B"}`,
            {
              category: `B`,
              countNotNull: 1,
              count: 2,
            },
          ],
          1,
        ],
      ]

      expect(latestMessage.getInner()).toEqual(expectedResult)
    })

    test(`with avg and count aggregates`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        amount: number
      }>()
      let latestMessage: any = null
      const messages: Array<MultiSet<any>> = []

      input.pipe(
        groupBy((data) => ({ category: data.category }), {
          average: avg((data) => data.amount),
          count: count(),
        }),
        output((message) => {
          latestMessage = message
          messages.push(message)
        }),
      )

      graph.finalize()

      // Initial data
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 10 }, 1],
          [{ category: `A`, amount: 20 }, 1],
          [{ category: `B`, amount: 30 }, 1],
        ]),
      )
      graph.run()

      // Verify we have the latest message
      expect(latestMessage).not.toBeNull()

      const expectedResult = [
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              average: 15,
              count: 2,
            },
          ],
          1,
        ],
        [
          [
            `{"category":"B"}`,
            {
              category: `B`,
              average: 30,
              count: 1,
            },
          ],
          1,
        ],
      ]

      expect(latestMessage.getInner()).toEqual(expectedResult)

      // --- Add a new record ---
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 30 }, 1],
          [{ category: `C`, amount: 50 }, 1],
        ]),
      )
      graph.run()

      const expectedAddResult = [
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              average: 15,
              count: 2,
            },
          ],
          -1,
        ],
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              average: 20,
              count: 3,
            },
          ],
          1,
        ],
        [
          [
            `{"category":"C"}`,
            {
              category: `C`,
              average: 50,
              count: 1,
            },
          ],
          1,
        ],
      ]

      expect(latestMessage.getInner()).toEqual(expectedAddResult)

      // --- Delete a record ---
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 10 }, -1], // Remove the first A record
        ]),
      )
      graph.run()

      const expectedDeleteResult = [
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              average: 20,
              count: 3,
            },
          ],
          -1,
        ],
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              average: 25,
              count: 2,
            },
          ],
          1,
        ],
      ]

      expect(latestMessage.getInner()).toEqual(expectedDeleteResult)
    })

    test(`retains signed aggregate state while a group is absent`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        amount: number
      }>()
      const messages: Array<MultiSet<any>> = []

      input.pipe(
        groupBy((data) => ({ category: data.category }), {
          total: sum((data) => data.amount),
          count: count(),
        }),
        output((message) => {
          messages.push(message)
        }),
      )

      graph.finalize()

      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 10 }, 1],
          [{ category: `A`, amount: 20 }, -1],
        ]),
      )
      graph.run()

      expect(messages).toHaveLength(0)

      input.sendData(new MultiSet([[{ category: `A`, amount: 30 }, 1]]))
      graph.run()

      expect(messages).toHaveLength(1)
      expect(messages[0]!.getInner()).toEqual([
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              total: 20,
              count: 1,
            },
          ],
          1,
        ],
      ])
    })

    test(`emits replacement deltas when a touched aggregate is unchanged`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        amount: number
      }>()
      const messages: Array<MultiSet<any>> = []

      input.pipe(
        groupBy((data) => ({ category: data.category }), {
          total: sum((data) => data.amount),
        }),
        output((message) => {
          messages.push(message)
        }),
      )

      graph.finalize()

      input.sendData(new MultiSet([[{ category: `A`, amount: 10 }, 1]]))
      graph.run()
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 5 }, 1],
          [{ category: `A`, amount: 5 }, -1],
        ]),
      )
      graph.run()

      expect(messages).toHaveLength(2)
      expect(messages[1]!.getInner()).toEqual([
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              total: 10,
            },
          ],
          -1,
        ],
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              total: 10,
            },
          ],
          1,
        ],
      ])
    })

    test(`deduplicates touched groups in first-touch and property order`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        amount: number
      }>()
      const messages: Array<MultiSet<any>> = []

      input.pipe(
        groupBy((data) => ({ category: data.category }), {
          total: sum((data) => data.amount),
          count: count(),
        }),
        output((message) => {
          messages.push(message)
        }),
      )

      graph.finalize()

      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 10 }, 1],
          [{ category: `B`, amount: 20 }, 1],
        ]),
      )
      graph.run()

      input.sendData(
        new MultiSet([
          [{ category: `B`, amount: 5 }, 1],
          [{ category: `A`, amount: 7 }, 1],
          [{ category: `B`, amount: 5 }, -1],
          [{ category: `A`, amount: 7 }, -1],
        ]),
      )
      graph.run()

      expect(messages).toHaveLength(2)
      const replacements = messages[1]!.getInner()
      expect(replacements).toEqual([
        [[`{"category":"B"}`, { category: `B`, total: 20, count: 1 }], -1],
        [[`{"category":"B"}`, { category: `B`, total: 20, count: 1 }], 1],
        [[`{"category":"A"}`, { category: `A`, total: 10, count: 1 }], -1],
        [[`{"category":"A"}`, { category: `A`, total: 10, count: 1 }], 1],
      ])
      for (const [[, row]] of replacements) {
        expect(Object.keys(row)).toEqual([`category`, `total`, `count`])
      }
    })

    test(`with min and max aggregates`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        amount: number
        date: Date
      }>()
      let latestMessage: any = null

      input.pipe(
        groupBy((data) => ({ category: data.category }), {
          minimum: min((data) => data.amount),
          maximum: max((data) => data.amount),
          min_date: min((data) => data.date),
          max_date: max((data) => data.date),
        }),
        output((message) => {
          latestMessage = message
        }),
      )

      graph.finalize()

      // Initial data
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 10, date: new Date(`2025/12/13`) }, 1],
          [{ category: `A`, amount: 20, date: new Date(`2025/12/15`) }, 1],
          [{ category: `A`, amount: 5, date: new Date(`2025/12/12`) }, 1],
          [{ category: `B`, amount: 30, date: new Date(`2025/12/12`) }, 1],
          [{ category: `B`, amount: 15, date: new Date(`2025/12/13`) }, 1],
        ]),
      )

      // Run the graph to process all messages
      graph.run()

      expect(latestMessage).not.toBeNull()

      const expectedResult = [
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              minimum: 5,
              maximum: 20,
              min_date: new Date(`2025/12/12`),
              max_date: new Date(`2025/12/15`),
            },
          ],
          1,
        ],
        [
          [
            `{"category":"B"}`,
            {
              category: `B`,
              minimum: 15,
              maximum: 30,
              min_date: new Date(`2025/12/12`),
              max_date: new Date(`2025/12/13`),
            },
          ],
          1,
        ],
      ]

      expect(latestMessage.getInner()).toEqual(expectedResult)
    })

    test(`with median and mode aggregates`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        amount: number
      }>()
      let latestMessage: any = null

      input.pipe(
        groupBy((data) => ({ category: data.category }), {
          middle: median((data) => data.amount),
          mostFrequent: mode((data) => data.amount),
        }),
        output((message) => {
          latestMessage = message
        }),
      )

      graph.finalize()

      // Initial data with pattern designed to test median and mode
      input.sendData(
        new MultiSet([
          // Category A: [10, 20, 20, 30, 50]
          // Median: 20, Mode: 20
          [{ category: `A`, amount: 10 }, 1],
          [{ category: `A`, amount: 20 }, 2], // Added twice to test mode
          [{ category: `A`, amount: 30 }, 1],
          [{ category: `A`, amount: 50 }, 1],

          // Category B: [5, 10, 15, 20]
          // Median: 12.5 (average of 10 and 15), Mode: 5, 10, 15, 20 (all appear once)
          [{ category: `B`, amount: 5 }, 1],
          [{ category: `B`, amount: 10 }, 1],
          [{ category: `B`, amount: 15 }, 1],
          [{ category: `B`, amount: 20 }, 1],
        ]),
      )

      // Run the graph to process all messages
      graph.run()

      expect(latestMessage).not.toBeNull()

      const expectedResult = [
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              middle: 20,
              mostFrequent: 20,
            },
          ],
          1,
        ],
        [
          [
            `{"category":"B"}`,
            {
              category: `B`,
              middle: 12.5,
              mostFrequent: 5, // First encountered value with highest frequency (all values appear once)
            },
          ],
          1,
        ],
      ]

      expect(latestMessage.getInner()).toEqual(expectedResult)
    })

    test(`complete group removal with sum aggregate`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        amount: number
      }>()
      let latestMessage: any = null

      input.pipe(
        groupBy((data) => ({ category: data.category }), {
          total: sum((data) => data.amount),
        }),
        output((message) => {
          latestMessage = message
        }),
      )

      graph.finalize()

      // Initial data
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 10 }, 1],
          [{ category: `A`, amount: 20 }, 1],
          [{ category: `B`, amount: 30 }, 1],
          [{ category: `C`, amount: 40 }, 1],
        ]),
      )
      graph.run()

      // Verify initial state
      expect(latestMessage).not.toBeNull()
      let result = latestMessage.getInner()
      expect(result).toHaveLength(3) // Should have 3 groups

      // Find the group for category A
      const categoryAGroup = result.find(
        ([key]: any) => key[0] === `{"category":"A"}`,
      )
      expect(categoryAGroup).toBeDefined()
      expect(categoryAGroup[0][1].total).toBe(30) // Sum of 10 + 20

      // Now remove ALL records from category A
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 10 }, -1],
          [{ category: `A`, amount: 20 }, -1],
        ]),
      )
      graph.run()

      // After removing all A records, the group should be completely removed
      // NOT return a group with total: 0
      result = latestMessage.getInner()

      // The result should contain the removal of the old group
      // but NOT the creation of a new group with total: 0
      const expectedResult = [
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              total: 30,
            },
          ],
          -1, // This should be removed
        ],
      ]

      expect(result).toEqual(expectedResult)

      // Verify no new group with total: 0 was created by checking that
      // we don't have any positive weight entries for category A
      const positiveCategoryAEntries = result.filter(
        ([key, , weight]: any) => key[0] === `{"category":"A"}` && weight > 0,
      )
      expect(positiveCategoryAEntries).toHaveLength(0)
    })

    test(`complete group removal with multiple aggregates`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        region: string
        amount: number
      }>()
      let latestMessage: any = null

      input.pipe(
        groupBy(
          (data) => ({
            category: data.category,
            region: data.region,
          }),
          {
            total: sum((data) => data.amount),
            count: count(),
            average: avg((data) => data.amount),
          },
        ),
        output((message) => {
          latestMessage = message
        }),
      )

      graph.finalize()

      // Initial data
      input.sendData(
        new MultiSet([
          [{ category: `A`, region: `East`, amount: 10 }, 1],
          [{ category: `A`, region: `East`, amount: 20 }, 1],
          [{ category: `A`, region: `West`, amount: 30 }, 1],
          [{ category: `B`, region: `East`, amount: 40 }, 1],
        ]),
      )
      graph.run()

      // Verify initial state
      expect(latestMessage).not.toBeNull()
      let result = latestMessage.getInner()
      expect(result).toHaveLength(3) // Should have 3 groups

      // Find the group for category A, region East
      const categoryAEastGroup = result.find(
        ([key]: any) => key[0] === `{"category":"A","region":"East"}`,
      )
      expect(categoryAEastGroup).toBeDefined()
      expect(categoryAEastGroup[0][1]).toEqual({
        category: `A`,
        region: `East`,
        total: 30, // 10 + 20
        count: 2,
        average: 15, // 30 / 2
      })

      // Now remove ALL records from category A, region East
      input.sendData(
        new MultiSet([
          [{ category: `A`, region: `East`, amount: 10 }, -1],
          [{ category: `A`, region: `East`, amount: 20 }, -1],
        ]),
      )
      graph.run()

      // After removing all A/East records, that group should be completely removed
      // NOT return a group with total: 0, count: 0, average: 0 (or NaN)
      result = latestMessage.getInner()

      // The result should contain the removal of the old group
      const expectedResult = [
        [
          [
            `{"category":"A","region":"East"}`,
            {
              category: `A`,
              region: `East`,
              total: 30,
              count: 2,
              average: 15,
            },
          ],
          -1, // This should be removed
        ],
      ]

      expect(result).toEqual(expectedResult)

      // Verify no new group with zero/empty values was created
      const positiveCategoryAEastEntries = result.filter(
        ([key, , weight]: any) =>
          key[0] === `{"category":"A","region":"East"}` && weight > 0,
      )
      expect(positiveCategoryAEastEntries).toHaveLength(0)
    })

    test(`group removal and re-addition with sum aggregate`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        amount: number
      }>()
      let latestMessage: any = null

      input.pipe(
        groupBy((data) => ({ category: data.category }), {
          total: sum((data) => data.amount),
        }),
        output((message) => {
          latestMessage = message
        }),
      )

      graph.finalize()

      // Step 1: Initial data
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 10 }, 1],
          [{ category: `A`, amount: 20 }, 1],
          [{ category: `B`, amount: 30 }, 1],
        ]),
      )
      graph.run()

      // Verify initial state
      expect(latestMessage).not.toBeNull()
      let result = latestMessage.getInner()
      expect(result).toHaveLength(2) // Should have 2 groups

      // Find the group for category A
      const categoryAGroup = result.find(
        ([key]: any) => key[0] === `{"category":"A"}`,
      )
      expect(categoryAGroup).toBeDefined()
      expect(categoryAGroup[0][1].total).toBe(30) // Sum of 10 + 20

      // Step 2: Remove ALL records from category A
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 10 }, -1],
          [{ category: `A`, amount: 20 }, -1],
        ]),
      )
      graph.run()

      // Verify group A is completely removed
      result = latestMessage.getInner()
      const expectedRemovalResult = [
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              total: 30,
            },
          ],
          -1, // Group should be removed
        ],
      ]
      expect(result).toEqual(expectedRemovalResult)

      // Step 3: Re-add records to category A with different values
      input.sendData(
        new MultiSet([
          [{ category: `A`, amount: 50 }, 1],
          [{ category: `A`, amount: 25 }, 1],
        ]),
      )
      graph.run()

      // Verify group A is recreated with correct new aggregate values
      result = latestMessage.getInner()
      const expectedReAdditionResult = [
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              total: 75, // 50 + 25 (new values, not the old 30)
            },
          ],
          1, // New group should be added
        ],
      ]
      expect(result).toEqual(expectedReAdditionResult)

      // Step 4: Verify no lingering effects by adding more data
      input.sendData(new MultiSet([[{ category: `A`, amount: 15 }, 1]]))
      graph.run()

      // Verify aggregate is updated correctly from the new baseline
      result = latestMessage.getInner()
      const expectedUpdateResult = [
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              total: 75, // Previous total
            },
          ],
          -1, // Remove old state
        ],
        [
          [
            `{"category":"A"}`,
            {
              category: `A`,
              total: 90, // 75 + 15
            },
          ],
          1, // Add new state
        ],
      ]
      expect(result).toEqual(expectedUpdateResult)
    })

    test(`group removal and re-addition with multiple aggregates`, () => {
      const graph = new D2()
      const input = graph.newInput<{
        category: string
        region: string
        amount: number
      }>()
      let latestMessage: any = null

      input.pipe(
        groupBy(
          (data) => ({
            category: data.category,
            region: data.region,
          }),
          {
            total: sum((data) => data.amount),
            count: count(),
            average: avg((data) => data.amount),
            minimum: min((data) => data.amount),
            maximum: max((data) => data.amount),
          },
        ),
        output((message) => {
          latestMessage = message
        }),
      )

      graph.finalize()

      // Step 1: Initial data
      input.sendData(
        new MultiSet([
          [{ category: `A`, region: `East`, amount: 10 }, 1],
          [{ category: `A`, region: `East`, amount: 20 }, 1],
          [{ category: `A`, region: `East`, amount: 30 }, 1],
          [{ category: `B`, region: `West`, amount: 100 }, 1],
        ]),
      )
      graph.run()

      // Verify initial state
      expect(latestMessage).not.toBeNull()
      let result = latestMessage.getInner()
      expect(result).toHaveLength(2) // Should have 2 groups

      // Find the group for category A, region East
      const categoryAEastGroup = result.find(
        ([key]: any) => key[0] === `{"category":"A","region":"East"}`,
      )
      expect(categoryAEastGroup).toBeDefined()
      expect(categoryAEastGroup[0][1]).toEqual({
        category: `A`,
        region: `East`,
        total: 60, // 10 + 20 + 30
        count: 3,
        average: 20, // 60 / 3
        minimum: 10,
        maximum: 30,
      })

      // Step 2: Remove ALL records from category A, region East
      input.sendData(
        new MultiSet([
          [{ category: `A`, region: `East`, amount: 10 }, -1],
          [{ category: `A`, region: `East`, amount: 20 }, -1],
          [{ category: `A`, region: `East`, amount: 30 }, -1],
        ]),
      )
      graph.run()

      // Verify group is completely removed
      result = latestMessage.getInner()
      const expectedRemovalResult = [
        [
          [
            `{"category":"A","region":"East"}`,
            {
              category: `A`,
              region: `East`,
              total: 60,
              count: 3,
              average: 20,
              minimum: 10,
              maximum: 30,
            },
          ],
          -1, // Group should be removed
        ],
      ]
      expect(result).toEqual(expectedRemovalResult)

      // Step 3: Re-add records to category A, region East with completely different values
      input.sendData(
        new MultiSet([
          [{ category: `A`, region: `East`, amount: 5 }, 1],
          [{ category: `A`, region: `East`, amount: 15 }, 1],
          [{ category: `A`, region: `East`, amount: 40 }, 1],
          [{ category: `A`, region: `East`, amount: 40 }, 1], // Duplicate to test aggregates properly
        ]),
      )
      graph.run()

      // Verify group is recreated with correct new aggregate values
      result = latestMessage.getInner()
      const expectedReAdditionResult = [
        [
          [
            `{"category":"A","region":"East"}`,
            {
              category: `A`,
              region: `East`,
              total: 100, // 5 + 15 + 40 + 40 (completely new calculation)
              count: 4,
              average: 25, // 100 / 4
              minimum: 5, // New minimum
              maximum: 40, // New maximum
            },
          ],
          1, // New group should be added
        ],
      ]
      expect(result).toEqual(expectedReAdditionResult)

      // Step 4: Remove some records and verify aggregates update correctly
      input.sendData(
        new MultiSet([
          [{ category: `A`, region: `East`, amount: 40 }, -1], // Remove one of the 40s
        ]),
      )
      graph.run()

      // Verify aggregates are updated correctly from the new baseline
      result = latestMessage.getInner()
      const expectedPartialRemovalResult = [
        [
          [
            `{"category":"A","region":"East"}`,
            {
              category: `A`,
              region: `East`,
              total: 100,
              count: 4,
              average: 25,
              minimum: 5,
              maximum: 40,
            },
          ],
          -1, // Remove old state
        ],
        [
          [
            `{"category":"A","region":"East"}`,
            {
              category: `A`,
              region: `East`,
              total: 60, // 5 + 15 + 40 (one 40 removed)
              count: 3,
              average: 20, // 60 / 3
              minimum: 5, // Still 5
              maximum: 40, // Still 40 (one remains)
            },
          ],
          1, // Add new state
        ],
      ]
      expect(result).toEqual(expectedPartialRemovalResult)
    })

    test(`keeps numeric fast-path metadata private`, () => {
      const aggregate = sum<number>() as any

      expect(Object.keys(aggregate.incremental)).toEqual([
        `initial`,
        `add`,
        `isZero`,
      ])
    })

    test(`does not specialize a custom aggregate that spoofs numeric metadata`, () => {
      type Row = { category: string; amount: number }
      const graph = new D2()
      const input = graph.newInput<Row>()
      let latestMessage: MultiSet<any> | undefined
      const squared = {
        preMap: (data: Row) => data.amount,
        reduce: (values: Array<[number, number]>) =>
          values.reduce(
            (total, [value, multiplicity]) =>
              total + value * value * multiplicity,
            100,
          ),
        incremental: {
          initial: () => 100,
          add: (current: number, value: number, multiplicity: number) =>
            current + value * value * multiplicity,
          isZero: (value: number) => value === 100,
          numeric: true,
        },
      }

      input.pipe(
        groupBy((data) => ({ category: data.category }), {
          squared,
          count: count(),
        }),
        output((message) => {
          latestMessage = message
        }),
      )
      graph.finalize()

      input.sendData(new MultiSet([[{ category: `A`, amount: 3 }, 1]]))
      graph.run()

      expect(latestMessage?.getInner()).toEqual([
        [[`{"category":"A"}`, { category: `A`, squared: 109, count: 1 }], 1],
      ])
    })

    test(`falls back when a registered aggregate is mutated`, () => {
      type Row = { category: string; amount: number }
      const graph = new D2()
      const input = graph.newInput<Row>()
      let latestMessage: MultiSet<any> | undefined
      const squared = sum<Row>((data) => data.amount) as any
      squared.incremental.add = (
        current: number,
        value: number,
        multiplicity: number,
      ) => current + value * value * multiplicity

      input.pipe(
        groupBy((data) => ({ category: data.category }), {
          squared,
          count: count(),
        }),
        output((message) => {
          latestMessage = message
        }),
      )
      graph.finalize()

      input.sendData(new MultiSet([[{ category: `A`, amount: 3 }, 1]]))
      graph.run()

      expect(latestMessage?.getInner()[0]?.[0][1]).toEqual({
        category: `A`,
        squared: 9,
        count: 1,
      })
    })

    test(`fuses inner join, map, and numeric pair groupBy`, () => {
      type Line = { quantity: number }
      type Product = { category: string; price: number }
      type Row = { category: string; count: number; value: number }
      const graph = new D2()
      const lines = graph.newInput<[number, Line]>()
      const products = graph.newInput<[number, Product]>()
      const messages: Array<MultiSet<any>> = []

      lines.pipe(
        innerJoin(products),
        map(
          ([, [line, product]]): Row => ({
            category: product.category,
            count: 1,
            value: line.quantity * product.price,
          }),
        ),
        groupBy((row) => ({ category: row.category }), {
          count: sum((row) => row.count),
          value: sum((row) => row.value),
        }),
        output((message) => messages.push(message)),
      )

      graph.finalize()

      lines.sendData(new MultiSet([[[1, { quantity: 2 }], 1]]))
      products.sendData(new MultiSet([[[1, { category: `A`, price: 10 }], 1]]))
      graph.run()

      products.sendData(
        new MultiSet([
          [[1, { category: `A`, price: 10 }], -1],
          [[1, { category: `B`, price: 12 }], 1],
        ]),
      )
      graph.run()

      lines.sendData(
        new MultiSet([
          [[1, { quantity: 2 }], -1],
          [[1, { quantity: 3 }], 1],
        ]),
      )
      graph.run()

      expect(messages).toEqual([
        new MultiSet([
          [[`{"category":"A"}`, { category: `A`, count: 1, value: 20 }], 1],
        ]),
        new MultiSet([
          [[`{"category":"A"}`, { category: `A`, count: 1, value: 20 }], -1],
          [[`{"category":"B"}`, { category: `B`, count: 1, value: 24 }], 1],
        ]),
        new MultiSet([
          [[`{"category":"B"}`, { category: `B`, count: 1, value: 24 }], -1],
          [[`{"category":"B"}`, { category: `B`, count: 1, value: 36 }], 1],
        ]),
      ])
    })

    test(`fused join falls back for multi-value keys on the opposite side`, () => {
      type Line = { quantity: number }
      type Product = { category: string; price: number }
      type Row = { category: string; count: number; value: number }
      const graph = new D2()
      const lines = graph.newInput<[number, Line]>()
      const products = graph.newInput<[number, Product]>()
      const messages: Array<MultiSet<any>> = []

      lines.pipe(
        innerJoin(products),
        map(
          ([, [line, product]]): Row => ({
            category: product.category,
            count: 1,
            value: line.quantity * product.price,
          }),
        ),
        groupBy((row) => ({ category: row.category }), {
          count: sum((row) => row.count),
          value: sum((row) => row.value),
        }),
        output((message) => messages.push(message)),
      )
      graph.finalize()

      // Multiple left values make getSingleValue() return null while the
      // opposite-side replacement is processed, forcing the iterator path.
      lines.sendData(
        new MultiSet([
          [[1, { quantity: 2 }], 1],
          [[1, { quantity: 3 }], 1],
        ]),
      )
      products.sendData(new MultiSet([[[1, { category: `A`, price: 10 }], 1]]))
      graph.run()

      products.sendData(
        new MultiSet([
          [[1, { category: `A`, price: 10 }], -1],
          [[1, { category: `B`, price: 12 }], 1],
        ]),
      )
      graph.run()

      expect(messages).toEqual([
        new MultiSet([
          [[`{"category":"A"}`, { category: `A`, count: 2, value: 50 }], 1],
        ]),
        new MultiSet([
          [[`{"category":"A"}`, { category: `A`, count: 2, value: 50 }], -1],
          [[`{"category":"B"}`, { category: `B`, count: 2, value: 60 }], 1],
        ]),
      ])
    })

    test(`fused join matches unfused output for simultaneous replacements`, () => {
      type Line = { quantity: number }
      type Product = { category: string; price: number }
      type Row = { category: string; count: number; value: number }

      const createGraph = (fused: boolean) => {
        const graph = new D2()
        const lines = graph.newInput<[number, Line]>()
        const products = graph.newInput<[number, Product]>()
        const messages: Array<MultiSet<any>> = []
        const join = innerJoin(products)
        const projection = map(
          ([, [line, product]]): Row => ({
            category: product.category,
            count: 1,
            value: line.quantity * product.price,
          }),
        )
        const aggregation = groupBy(
          (row: Row) => ({ category: row.category }),
          {
            count: sum((row: Row) => row.count),
            value: sum((row: Row) => row.value),
          },
        )

        if (fused) {
          lines.pipe(
            join,
            projection,
            aggregation,
            output((message) => messages.push(message)),
          )
        } else {
          // Splitting the pipe call is an exact unfused reference graph.
          lines.pipe(join).pipe(
            projection,
            aggregation,
            output((message) => messages.push(message)),
          )
        }
        graph.finalize()
        return { graph, lines, products, messages }
      }

      const fused = createGraph(true)
      const reference = createGraph(false)
      for (const fixture of [fused, reference]) {
        fixture.lines.sendData(new MultiSet([[[1, { quantity: 2 }], 1]]))
        fixture.products.sendData(
          new MultiSet([[[1, { category: `A`, price: 10 }], 1]]),
        )
        fixture.graph.run()

        fixture.lines.sendData(
          new MultiSet([
            [[1, { quantity: 2 }], -1],
            [[1, { quantity: 3 }], 1],
          ]),
        )
        fixture.products.sendData(
          new MultiSet([
            [[1, { category: `A`, price: 10 }], -1],
            [[1, { category: `B`, price: 12 }], 1],
          ]),
        )
        fixture.graph.run()
      }

      expect(fused.messages).toEqual(reference.messages)
      expect(fused.messages.at(-1)).toEqual(
        new MultiSet([
          [[`{"category":"A"}`, { category: `A`, count: 1, value: 20 }], -1],
          [[`{"category":"B"}`, { category: `B`, count: 1, value: 36 }], 1],
        ]),
      )
    })
  })
})
