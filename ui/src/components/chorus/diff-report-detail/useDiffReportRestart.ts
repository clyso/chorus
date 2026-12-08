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

import { useDialog } from '@clyso/clyso-ui-kit';
import { storeToRefs } from 'pinia';
import { useI18n } from 'vue-i18n';
import i18nDiffReportDetail from '@/components/chorus/diff-report-detail/i18nDiffReportDetail';
import { useChorusDiffReportDetailStore } from '@/stores/chorusDiffReportDetailStore';
import { useChorusNotification } from '@/utils/composables/useChorusNotification';
import { IconName } from '@/utils/types/icon';

export function useDiffReportRestart() {
  const { t } = useI18n({ messages: i18nDiffReportDetail });
  const store = useChorusDiffReportDetailStore();
  const { isRestartLoading } = storeToRefs(store);
  const { createNotification, createRetryNotification } =
    useChorusNotification();
  const { createDialog } = useDialog();

  async function restartDiffReport() {
    try {
      await store.restartDiffReport();

      createNotification({
        type: 'success',
        title: t('restartSuccessTitle'),
        content: t('restartSuccessContent'),
        duration: 4000,
      });
    } catch (error: unknown) {
      createRetryNotification({
        title: t('restartErrorTitle'),
        message: t('restartErrorContent'),
        error,
        positiveText: t('restartErrorAction'),
        positiveHandler: () => {
          restartDiffReport();
        },
      });
    }
  }

  function handleRestart() {
    createDialog({
      type: 'warning',
      iconName: IconName.BASE_REFRESH,
      title: t('restartConfirmTitle'),
      content: t('restartConfirmContent'),
      positiveText: t('restartConfirmAction'),
      negativeText: t('restartCancelAction'),
      positiveHandler: () => restartDiffReport(),
    });
  }

  return { handleRestart, isRestartLoading };
}
