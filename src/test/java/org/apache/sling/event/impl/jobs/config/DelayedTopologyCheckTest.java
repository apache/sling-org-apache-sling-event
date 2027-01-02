/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.sling.event.impl.jobs.config;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.sling.api.resource.Resource;
import org.apache.sling.api.resource.ResourceResolverFactory;
import org.apache.sling.discovery.ClusterView;
import org.apache.sling.discovery.InstanceDescription;
import org.apache.sling.discovery.TopologyEvent;
import org.apache.sling.discovery.TopologyView;
import org.apache.sling.event.impl.TestUtil;
import org.apache.sling.event.impl.jobs.config.QueueConfigurationManager.QueueInfo;
import org.apache.sling.event.impl.support.ResourceHelper;
import org.apache.sling.event.jobs.Job;
import org.apache.sling.event.jobs.QueueConfiguration;
import org.apache.sling.testing.mock.sling.junit.SlingContext;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.Mockito;
import org.osgi.service.condition.Condition;
import org.slf4j.LoggerFactory;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Delayed topology check after topology and property changes, verified with a persisted,
 * unassigned job that the leader has to assign once the check runs.
 */
public class DelayedTopologyCheckTest {

    private static final String ROOT = "/var/eventing/jobs";
    private static final String UNASSIGNED = ROOT + "/unassigned";
    private static final String ASSIGNED = ROOT + "/assigned";
    private static final String TOPIC = "example/work";
    private static final String JOB_PATH = "/example.work/2026/1/1/10/0/job1";

    private static final String LOCAL = "instance-a";
    private static final String OTHER = "instance-b";

    @Rule
    public final SlingContext ctx = new SlingContext();

    private final ManualScheduler scheduler = new ManualScheduler();

    private final List<Boolean> listenerEvents = new CopyOnWriteArrayList<>();

    private JobManagerConfiguration config;

    private TopologyView view;

    @Before
    public void setUp() throws Exception {
        final ResourceResolverFactory factory = ctx.getService(ResourceResolverFactory.class);
        config = Mockito.spy(new JobManagerConfiguration());
        ((AtomicBoolean) TestUtil.getFieldValue(config, "active")).set(true);
        config.setScheduler(scheduler);
        Mockito.doAnswer(inv -> factory.getAdministrativeResourceResolver(null))
                .when(config)
                .createResourceResolver();
        Mockito.doReturn(UNASSIGNED).when(config).getUnassignedJobsPath();
        Mockito.doReturn(ASSIGNED).when(config).getAssginedJobsPath();
        Mockito.doReturn(ASSIGNED + "/" + LOCAL).when(config).getLocalJobsPath();
        Mockito.doReturn(LoggerFactory.getLogger("audit")).when(config).getAuditLogger();

        final InternalQueueConfiguration queueConfig = mock(InternalQueueConfiguration.class);
        Mockito.when(queueConfig.getType()).thenReturn(QueueConfiguration.Type.UNORDERED);
        final QueueInfo info = new QueueInfo();
        info.queueConfiguration = queueConfig;
        info.queueName = "example";
        final QueueConfigurationManager qcm = mock(QueueConfigurationManager.class);
        Mockito.when(qcm.getQueueInfo(Mockito.anyString())).thenReturn(info);
        Mockito.doReturn(qcm).when(config).getQueueConfigurationManager();

        config.bindJobProcessingEnabledCondition(mock(Condition.class));
        config.addListener(listenerEvents::add);
        ctx.create().resource(UNASSIGNED);
        ctx.create().resource(ASSIGNED);
    }

    /**
     * Property-only changes, faster than the delay, with the advertised topics of an unrelated
     * consumer changing every time: listeners still see each topic change, and the job submitted
     * during the topology change is assigned within the first delay.
     */
    @Test
    public void testChangingUnrelatedTopicsDoNotPostponeAssignment() throws Exception {
        startAndSubmitDuringChange(LOCAL);
        listenerEvents.clear();

        for (int i = 0; i < 10; i++) {
            final int due = scheduler.pendingCount();
            changeTopology(TopologyEvent.Type.PROPERTIES_CHANGED, LOCAL, TOPIC + ",unrelated/topic" + i);
            scheduler.runFirst(due);
            if (i == 0) {
                assertAssigned();
            }
        }
        assertTrue("topic changes still invalidate the queues", listenerEvents.contains(Boolean.FALSE));
        assertTrue("listeners are reactivated", listenerEvents.contains(Boolean.TRUE));
        assertAssigned();
    }

    /**
     * Property-only changes that keep the advertised topics also do not postpone assignment.
     */
    @Test
    public void testUnchangedTopicsDoNotPostponeAssignment() throws Exception {
        startAndSubmitDuringChange(LOCAL);
        listenerEvents.clear();

        final int due = scheduler.pendingCount();
        changeTopology(TopologyEvent.Type.PROPERTIES_CHANGED, LOCAL, TOPIC);
        assertEquals("pending check is kept", due, scheduler.pendingCount());
        scheduler.runFirst(due);

        assertFalse("unchanged topics do not stop processing", listenerEvents.contains(Boolean.FALSE));
        assertAssigned();
    }

    /**
     * A leadership change invalidates the check scheduled for the old topology; the new
     * leader does not assign, and the job is assigned once leadership returns.
     */
    @Test
    public void testLeaderRolloverInvalidatesScheduledCheck() throws Exception {
        startAndSubmitDuringChange(LOCAL);
        final List<Runnable> oldChecks = scheduler.pendingTasks();

        changeTopology(TopologyEvent.Type.TOPOLOGY_CHANGING, null, null);
        changeTopology(TopologyEvent.Type.TOPOLOGY_CHANGED, OTHER, TOPIC);
        // the check scheduled while this instance was leader fires late
        listenerEvents.clear();
        oldChecks.forEach(Runnable::run);
        assertTrue("invalidated check does nothing", listenerEvents.isEmpty());
        assertUnassigned();

        scheduler.runAll();
        assertTrue(listenerEvents.contains(Boolean.TRUE));
        assertUnassigned();

        changeTopology(TopologyEvent.Type.TOPOLOGY_CHANGING, null, null);
        changeTopology(TopologyEvent.Type.TOPOLOGY_CHANGED, LOCAL, TOPIC);
        scheduler.runAll();
        assertAssigned();
    }

    /**
     * A property event that unexpectedly changes leadership is treated like a topology change.
     */
    @Test
    public void testPropertyEventWithLeaderChangeReschedules() throws Exception {
        startAndSubmitDuringChange(LOCAL);
        final List<Runnable> oldChecks = scheduler.pendingTasks();

        changeTopology(TopologyEvent.Type.PROPERTIES_CHANGED, OTHER, TOPIC);
        listenerEvents.clear();
        oldChecks.forEach(Runnable::run);
        assertTrue("invalidated check does nothing", listenerEvents.isEmpty());
        assertEquals("a new check is scheduled", oldChecks.size() + 1, scheduler.pendingCount());
        scheduler.runAll();
        assertUnassigned();
    }

    /**
     * A property event whose view moves the instances to a different cluster view is not
     * property-only: the scheduled check is invalidated and a new one is scheduled.
     */
    @Test
    public void testPropertyEventWithClusterViewChangeReschedules() throws Exception {
        startAndSubmitDuringChange(LOCAL);
        final List<Runnable> oldChecks = scheduler.pendingTasks();

        final TopologyView oldView = this.view;
        final TopologyView newView = createView(LOCAL, TOPIC, "other-cluster");
        Mockito.when(oldView.isCurrent()).thenReturn(false);
        config.doHandleTopologyEvent(new TopologyEvent(TopologyEvent.Type.PROPERTIES_CHANGED, oldView, newView));
        this.view = newView;

        listenerEvents.clear();
        oldChecks.forEach(Runnable::run);
        assertTrue("invalidated check does nothing", listenerEvents.isEmpty());
        assertEquals("a new check is scheduled", oldChecks.size() + 1, scheduler.pendingCount());
        scheduler.runAll();
        assertAssigned();
    }

    /**
     * Shutdown invalidates a check that was kept across property changes.
     */
    @Test
    public void testDeactivateInvalidatesKeptCheck() throws Exception {
        startAndSubmitDuringChange(LOCAL);
        changeTopology(TopologyEvent.Type.PROPERTIES_CHANGED, LOCAL, TOPIC + ",unrelated/topic");
        final List<Runnable> checks = scheduler.pendingTasks();
        assertEquals(1, checks.size());

        config.deactivate();
        listenerEvents.clear();
        checks.forEach(Runnable::run);

        assertTrue(listenerEvents.isEmpty());
        assertUnassigned();
    }

    private void startAndSubmitDuringChange(final String leader) throws Exception {
        changeTopology(TopologyEvent.Type.TOPOLOGY_INIT, leader, TOPIC);
        changeTopology(TopologyEvent.Type.TOPOLOGY_CHANGING, null, null);
        persistUnassignedJob();
        changeTopology(TopologyEvent.Type.TOPOLOGY_CHANGED, leader, TOPIC);
        assertEquals(1, scheduler.pendingCount());
        assertUnassigned();
    }

    private void changeTopology(final TopologyEvent.Type type, final String leader, final String localTopics) {
        final TopologyView oldView = this.view;
        final TopologyView newView = leader == null ? null : createView(leader, localTopics);
        if (oldView != null && newView != null) {
            Mockito.when(oldView.isCurrent()).thenReturn(false);
        }
        config.doHandleTopologyEvent(new TopologyEvent(type, oldView, newView));
        if (newView != null) {
            this.view = newView;
        } else if (oldView != null) {
            Mockito.when(oldView.isCurrent()).thenReturn(false);
        }
    }

    private void persistUnassignedJob() throws Exception {
        final Map<String, Object> props = new HashMap<>();
        props.put("sling:resourceType", ResourceHelper.RESOURCE_TYPE_JOB);
        props.put(ResourceHelper.PROPERTY_JOB_ID, "job1");
        props.put(ResourceHelper.PROPERTY_JOB_TOPIC, TOPIC);
        props.put(Job.PROPERTY_JOB_CREATED_INSTANCE, LOCAL);
        ResourceHelper.createAndCommitResource(ctx.resourceResolver(), UNASSIGNED + JOB_PATH, props);
    }

    private void assertUnassigned() {
        ctx.resourceResolver().refresh();
        assertNotNull("job is unassigned", ctx.resourceResolver().getResource(UNASSIGNED + JOB_PATH));
        assertNull(ctx.resourceResolver().getResource(ASSIGNED + "/" + LOCAL + JOB_PATH));
    }

    private void assertAssigned() {
        ctx.resourceResolver().refresh();
        final Resource assigned = ctx.resourceResolver().getResource(ASSIGNED + "/" + LOCAL + JOB_PATH);
        assertNotNull("job is assigned to the consumer", assigned);
        assertEquals(LOCAL, assigned.getValueMap().get(Job.PROPERTY_JOB_TARGET_INSTANCE, String.class));
        assertNull(ctx.resourceResolver().getResource(UNASSIGNED + JOB_PATH));
    }

    /** Two-instance cluster; the local instance advertises {@code localTopics}. */
    private static TopologyView createView(final String leader, final String localTopics) {
        return createView(leader, localTopics, "cluster");
    }

    private static TopologyView createView(final String leader, final String localTopics, final String clusterId) {
        final TopologyView view = mock(TopologyView.class);
        Mockito.when(view.isCurrent()).thenReturn(true);
        final ClusterView cluster = mock(ClusterView.class);
        Mockito.when(cluster.getId()).thenReturn(clusterId);
        final Map<String, String> topics = new LinkedHashMap<>();
        topics.put(LOCAL, localTopics);
        topics.put(OTHER, "other/topic");
        final Set<InstanceDescription> instances = new LinkedHashSet<>();
        final List<InstanceDescription> list = new ArrayList<>();
        for (final Map.Entry<String, String> e : topics.entrySet()) {
            final InstanceDescription desc = mock(InstanceDescription.class);
            Mockito.when(desc.getSlingId()).thenReturn(e.getKey());
            Mockito.when(desc.isLocal()).thenReturn(LOCAL.equals(e.getKey()));
            Mockito.when(desc.isLeader()).thenReturn(leader.equals(e.getKey()));
            Mockito.when(desc.getProperty(TopologyCapabilities.PROPERTY_TOPICS)).thenReturn(e.getValue());
            Mockito.when(desc.getClusterView()).thenReturn(cluster);
            instances.add(desc);
            list.add(desc);
            if (LOCAL.equals(e.getKey())) {
                Mockito.when(view.getLocalInstance()).thenReturn(desc);
            }
        }
        Mockito.when(cluster.getInstances()).thenReturn(list);
        Mockito.when(view.getInstances()).thenReturn(instances);
        Mockito.when(view.getClusterViews()).thenReturn(java.util.Collections.singleton(cluster));
        return view;
    }
}
