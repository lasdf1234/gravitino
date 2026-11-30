/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.maintenance.scheduler.job.commit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.kagkarlsson.scheduler.ScheduledExecution;
import com.github.kagkarlsson.scheduler.SchedulerClient;
import com.github.kagkarlsson.scheduler.task.TaskInstanceId;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.Config;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.maintenance.MaintenanceActionManager;
import org.apache.gravitino.maintenance.policy.MaintenanceAuthConfigs;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec;
import org.apache.gravitino.maintenance.scheduler.policy.NearestMaintenancePolicyResolver;
import org.apache.gravitino.maintenance.storage.service.TableMaintenanceActionMetaService;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.storage.relational.service.PolicyMetaService;
import org.apache.gravitino.storage.relational.service.TableMetaService;
import org.apache.gravitino.utils.NamespaceUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestCommitJobPlanner {

  private static final String METALAKE = "ml";
  private static final long TABLE_ID = 101L;
  private static final long COMPACTION_ID = 11L;
  private static final long EXPIRE_ID = 13L;
  private static final long CLAIM_TIMEOUT_MS = 60_000L;
  private static final NameIdentifier TABLE = NameIdentifier.of(METALAKE, "iceberg", "db", "t");

  private final TableMaintenanceActionMetaService actionMeta =
      mock(TableMaintenanceActionMetaService.class);
  private final PolicyMetaService policies = mock(PolicyMetaService.class);
  private final SchedulerClient client = mock(SchedulerClient.class);

  @Test
  void testPlansWholeChainWhenNothingIsCoolingDown() {
    Optional<MaintenanceJobSpec> spec =
        plan(compaction(COMPACTION_ID, null), snapshotExpiration(EXPIRE_ID, null));

    Assertions.assertTrue(spec.isPresent());
    Assertions.assertEquals(List.of(COMPACTION_ID, EXPIRE_ID), policyIds(spec.get()));
  }

  @Test
  void testDropsOnlyMembersInsideCooldown() {
    when(actionMeta.maxFinishedAt(TABLE_ID, COMPACTION_ID)).thenReturn(System.currentTimeMillis());

    Optional<MaintenanceJobSpec> spec =
        plan(compaction(COMPACTION_ID, null), snapshotExpiration(EXPIRE_ID, null));

    Assertions.assertTrue(spec.isPresent());
    Assertions.assertEquals(List.of(EXPIRE_ID), policyIds(spec.get()));
  }

  @Test
  void testSkipsWhenEveryMemberIsInsideCooldown() {
    long now = System.currentTimeMillis();
    when(actionMeta.maxFinishedAt(TABLE_ID, COMPACTION_ID)).thenReturn(now);
    when(actionMeta.maxFinishedAt(TABLE_ID, EXPIRE_ID)).thenReturn(now);

    Assertions.assertTrue(
        plan(compaction(COMPACTION_ID, null), snapshotExpiration(EXPIRE_ID, null)).isEmpty());
  }

  @Test
  void testZeroMinIntervalMeansNoCooldown() {
    when(actionMeta.maxFinishedAt(TABLE_ID, COMPACTION_ID)).thenReturn(System.currentTimeMillis());

    Optional<MaintenanceJobSpec> spec = plan(compaction(COMPACTION_ID, 0L), null);

    Assertions.assertTrue(spec.isPresent());
    Assertions.assertEquals(List.of(COMPACTION_ID), policyIds(spec.get()));
  }

  @Test
  void testPolicyMinIntervalOverridesServerDefault() {
    // Finished 10s ago: inside the 1h server default, outside the policy's 1ms override.
    when(actionMeta.maxFinishedAt(TABLE_ID, COMPACTION_ID))
        .thenReturn(System.currentTimeMillis() - 10_000L);

    Assertions.assertTrue(plan(compaction(COMPACTION_ID, null), null).isEmpty());

    Optional<MaintenanceJobSpec> spec = plan(compaction(COMPACTION_ID, 1L), null);
    Assertions.assertTrue(spec.isPresent());
    Assertions.assertEquals(List.of(COMPACTION_ID), policyIds(spec.get()));
  }

  @Test
  void testSkipsWhenCommitJobAlreadyQueued() {
    @SuppressWarnings("unchecked")
    ScheduledExecution<Object> queued = mock(ScheduledExecution.class);
    when(client.getScheduledExecution(any(TaskInstanceId.class))).thenReturn(Optional.of(queued));

    Assertions.assertTrue(plan(compaction(COMPACTION_ID, null), null).isEmpty());
    verify(policies, never()).getPolicyById(anyLong());
  }

  @Test
  void testIgnoresPoliciesWithoutCommitTrigger() {
    PolicyEntity timeTriggered =
        entity(
            COMPACTION_ID,
            Policy.BuiltInType.ICEBERG_COMPACTION,
            compactionContent("0 0 2 * * ?", null, null),
            true);

    Assertions.assertTrue(plan(timeTriggered, null).isEmpty());
  }

  @Test
  void testIgnoresDisabledPolicies() {
    PolicyEntity disabled =
        entity(
            COMPACTION_ID,
            Policy.BuiltInType.ICEBERG_COMPACTION,
            compactionContent(null, true, null),
            false);

    Assertions.assertTrue(plan(disabled, null).isEmpty());
  }

  private Optional<MaintenanceJobSpec> plan(
      @Nullable PolicyEntity compaction, @Nullable PolicyEntity snapshotExpiration) {
    NearestMaintenancePolicyResolver nearest = mock(NearestMaintenancePolicyResolver.class);
    register(nearest, Policy.BuiltInType.ICEBERG_COMPACTION, compaction);
    register(nearest, Policy.BuiltInType.ICEBERG_SNAPSHOT_EXPIRATION, snapshotExpiration);

    TableEntity table = mock(TableEntity.class);
    when(table.id()).thenReturn(TABLE_ID);
    TableMetaService tables = mock(TableMetaService.class);
    when(tables.getTableByIdentifier(TABLE)).thenReturn(table);

    CommitJobPlanner planner =
        new CommitJobPlanner(
            config(),
            new MaintenanceActionManager(actionMeta, CLAIM_TIMEOUT_MS),
            tables,
            policies,
            () -> nearest);
    return planner.plan(client, TABLE);
  }

  private void register(
      NearestMaintenancePolicyResolver nearest,
      Policy.BuiltInType type,
      @Nullable PolicyEntity policy) {
    if (policy == null) {
      return;
    }
    when(nearest.resolveWinnerId(eq(METALAKE), any(MetadataObject.class), eq(type)))
        .thenReturn(Optional.of(policy.id()));
    when(policies.getPolicyById(policy.id())).thenReturn(policy);
  }

  private static List<Long> policyIds(MaintenanceJobSpec spec) {
    return spec.getTasks().stream()
        .map(MaintenanceJobSpec.Task::getPolicyId)
        .collect(Collectors.toList());
  }

  private static Config config() {
    Config config = new Config(false) {};
    config.loadFromMap(
        Map.of(
            MaintenanceAuthConfigs.GRAVITINO_MAINTENANCE_GRAVITINO_AUTH_URI.getKey(),
            "http://localhost:8090"),
        t -> true);
    return config;
  }

  private static PolicyEntity compaction(long id, @Nullable Long minIntervalMs) {
    return entity(
        id,
        Policy.BuiltInType.ICEBERG_COMPACTION,
        compactionContent(null, true, minIntervalMs),
        true);
  }

  private static PolicyEntity snapshotExpiration(long id, @Nullable Long minIntervalMs) {
    return entity(
        id,
        Policy.BuiltInType.ICEBERG_SNAPSHOT_EXPIRATION,
        PolicyContents.icebergSnapshotExpiration(null, true, minIntervalMs, Map.of(), Map.of()),
        true);
  }

  private static PolicyContent compactionContent(
      @Nullable String timeTrigger, @Nullable Boolean commitTrigger, @Nullable Long minIntervalMs) {
    return PolicyContents.icebergDataCompaction(
        IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE,
        IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
        IcebergDataCompactionContent.DEFAULT_DATA_FILE_MSE_WEIGHT,
        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_NUMBER_WEIGHT,
        IcebergDataCompactionContent.DEFAULT_MAX_PARTITION_NUM,
        "binpack",
        "",
        Map.of(),
        timeTrigger,
        commitTrigger,
        minIntervalMs,
        Map.of(),
        Map.of());
  }

  private static PolicyEntity entity(
      long id, Policy.BuiltInType type, PolicyContent content, boolean enabled) {
    return PolicyEntity.builder()
        .withId(id)
        .withName("p-" + id)
        .withNamespace(NamespaceUtil.ofPolicy(METALAKE))
        .withPolicyType(type)
        .withEnabled(enabled)
        .withContent(content)
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.EPOCH).build())
        .build();
  }
}
