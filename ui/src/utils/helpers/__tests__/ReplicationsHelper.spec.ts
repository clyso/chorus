/*
 * Copyright © 2026 Clyso GmbH
 *
 *  Licensed under the GNU Affero General Public License, Version 3.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  https://www.gnu.org/licenses/agpl-3.0.html
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

import { describe, expect, it } from 'vitest';
import { ReplicationsHelper } from '@/utils/helpers/ReplicationsHelper';

const base = { user: 'user1', fromStorage: 'main', toStorage: 'backup' };

describe('ReplicationsHelper.getReplicationId', () => {
  it('tells apart bucket names that join into the same text', () => {
    expect(
      ReplicationsHelper.getReplicationId({
        ...base,
        fromBucket: 'photos',
        toBucket: '2024logs',
      }),
    ).not.toBe(
      ReplicationsHelper.getReplicationId({
        ...base,
        fromBucket: 'photos2024',
        toBucket: 'logs',
      }),
    );
  });

  it('tells apart storages without buckets that join into the same text', () => {
    expect(
      ReplicationsHelper.getReplicationId({
        user: 'user1',
        fromStorage: 'ab',
        toStorage: 'c',
      }),
    ).not.toBe(
      ReplicationsHelper.getReplicationId({
        user: 'user1',
        fromStorage: 'a',
        toStorage: 'bc',
      }),
    );
  });
});
