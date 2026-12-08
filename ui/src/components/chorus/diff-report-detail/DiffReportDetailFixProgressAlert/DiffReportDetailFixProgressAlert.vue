<!--
  - Copyright © 2026 Clyso GmbH
  -
  -  Licensed under the GNU Affero General Public License, Version 3.0 (the "License");
  -  you may not use this file except in compliance with the License.
  -  You may obtain a copy of the License at
  -
  -  https://www.gnu.org/licenses/agpl-3.0.html
  -
  -  Unless required by applicable law or agreed to in writing, software
  -  distributed under the License is distributed on an "AS IS" BASIS,
  -  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  -  See the License for the specific language governing permissions and
  -  limitations under the License.
  -->

<script setup lang="ts">
  import { CAlert, CButton, CIcon, CTag } from '@clyso/clyso-ui-kit';
  import { storeToRefs } from 'pinia';
  import { computed } from 'vue';
  import { useI18n } from 'vue-i18n';
  import i18nDiffReportDetail from '@/components/chorus/diff-report-detail/i18nDiffReportDetail';
  import { useChorusDiffReportDetailStore } from '@/stores/chorusDiffReportDetailStore';
  import { IconName } from '@/utils/types/icon';
  import DiffReportDetailProgress from '@/components/chorus/diff-report-detail/DiffReportDetailProgress/DiffReportDetailProgress.vue';
  import { useDiffReportRestart } from '@/components/chorus/diff-report-detail/useDiffReportRestart';

  const { t } = useI18n({ messages: i18nDiffReportDetail });
  const detailStore = useChorusDiffReportDetailStore();
  const { report } = storeToRefs(detailStore);
  const { handleRestart, isRestartLoading } = useDiffReportRestart();

  const isFixDone = computed(() => report.value?.fixReady ?? false);
</script>

<template>
  <div class="diff-report-detail-fix-progress-alert">
    <CAlert :type="isFixDone ? 'success' : 'info'">
      <template #header>
        <div class="diff-report-detail-fix-progress-alert__header">
          {{
            isFixDone
              ? t('fixBannerCompletedTitle')
              : t('fixBannerInProgressTitle')
          }}

          <CTag
            v-if="isFixDone"
            type="primary"
            size="small"
            round
            :bordered="false"
          >
            {{ t('fixBannerActionRequired') }}
          </CTag>
        </div>
      </template>

      <div class="diff-report-detail-fix-progress-alert__progress">
        <DiffReportDetailProgress type="fix" />
      </div>

      <div
        v-if="isFixDone"
        class="diff-report-detail-fix-progress-alert__restart"
      >
        <div>
          <p class="diff-report-detail-fix-progress-alert__restart-title">
            {{ t('fixBannerRestartTitle') }}
          </p>
          <p class="diff-report-detail-fix-progress-alert__restart-text">
            {{ t('fixBannerCompletedContent') }}
          </p>
        </div>

        <CButton
          type="primary"
          :loading="isRestartLoading"
          @click="handleRestart"
        >
          <template #icon>
            <CIcon
              :is-inline="true"
              :name="IconName.BASE_REFRESH"
            />
          </template>
          {{ t('restartAction') }}
        </CButton>
      </div>
    </CAlert>
  </div>
</template>

<style lang="scss" scoped>
  @use '@/styles/utils' as utils;

  .diff-report-detail-fix-progress-alert {
    &__header {
      display: flex;
      align-items: center;
      gap: utils.unit(3);
    }

    &__progress {
      margin-bottom: utils.unit(6);
    }

    &__restart {
      display: flex;
      align-items: center;
      justify-content: space-between;
    }

    &__restart-title {
      font-weight: utils.$font-weight-semibold;
    }

    &__restart-text {
      color: var(--text-color-3);
    }
  }
</style>
