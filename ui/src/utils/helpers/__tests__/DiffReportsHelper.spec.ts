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
import { createMemoryHistory, createRouter } from 'vue-router';
import { DiffReportsHelper } from '../DiffReportsHelper';

const router = createRouter({
  history: createMemoryHistory(),
  routes: [{ path: '/detail', component: {} }],
});

describe('DiffReportsHelper location query', () => {
  it.each([
    { storage: 'east', bucket: 'photos' },
    { storage: 'east', bucket: 'tenant:photos' },
    { storage: 'east', bucket: 'tenant:photos:2026' },
    { storage: 'us:east', bucket: 'tenant:photos' },
    { storage: 'us%3Aeast', bucket: 'photos' },
  ])('keeps $storage and $bucket through the URL', (location) => {
    const from = DiffReportsHelper.formatLocationForQuery(location);
    const url = router.resolve({ path: '/detail', query: { from } }).fullPath;

    expect(
      DiffReportsHelper.parseQueryParamsToLocations(
        router.resolve(url).query.from,
      ),
    ).toEqual([location]);
  });

  it('opens a link with an unescaped container name', () => {
    expect(
      DiffReportsHelper.parseQueryParamsToLocations('east:tenant:photos'),
    ).toEqual([{ storage: 'east', bucket: 'tenant:photos' }]);
  });

  it.each(['east', 'east:', ':photos'])('rejects %s', (param) => {
    expect(DiffReportsHelper.parseLocationFromQuery(param)).toBeNull();
  });
});
