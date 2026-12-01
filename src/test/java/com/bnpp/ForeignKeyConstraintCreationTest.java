package com.bnpp;

import com.bnpp.model.*;
import com.bnpp.service.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import javax.sql.DataSource;
import java.io.File;
import java.sql.*;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
public class ForeignKeyConstraintCreationTest {

    @Autowired
    private XmlSchemaDiscoveryService xmlSchemaDiscoveryService;

    @Autowired
    private SchemaProvisioningService schemaProvisioningService;

    @Autowired
    private DynamicDataSourceService dataSourceService;

    @Autowired
    private AuditGovernanceService auditGovernanceService;

    @Autowired
    private XmlStreamingParserService xmlStreamingParserService;

    @Autowired
    private CanonicalNormalizationService canonicalNormalizationService;

    @Autowired
    private DynamicBatchJobService dynamicBatchJobService;

    @Autowired
    private BatchPipelineJobService batchPipelineJobService;

    private DbConnectionConfig testConfig;

    @BeforeEach
    void setUp() {
        testConfig = new DbConnectionConfig();
        testConfig.setUrl("jdbc:h2:mem:fk_testdb_" + System.currentTimeMillis() + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL");
        testConfig.setUsername("sa");
        testConfig.setPassword("");
        testConfig.setEngine("H2");
        testConfig.setSchema("PUBLIC");
    }

    @Test
    void testCreateForeignKeyConstraintsAfterDataTransfer() throws Exception {
        File xmlFile = new File("sample-data", "test.xml");
        assertTrue(xmlFile.exists(), "sample-data/test.xml must exist");

        // 1. Generate ingestion.json mappings from test.xml
        List<FieldMapping> mappings = xmlSchemaDiscoveryService.generateIngestionJson(xmlFile.getAbsolutePath());
        assertNotNull(mappings);

        List<FieldMapping> fkMappings = mappings.stream()
                .filter(m -> "FK".equalsIgnoreCase(m.getConstraintType()))
                .toList();
        assertEquals(12, fkMappings.size(), "Should have exactly 12 FK mappings in test.xml");

        // 2. Register file in governance & provision tables
        FileHistoryRecord fileRec = auditGovernanceService.registerOrResolveFile(
                testConfig, xmlFile.getAbsolutePath(), "CANOPY_TEST", "VND-CANOPY", null, "TEST_USER"
        );
        schemaProvisioningService.provisionAllTables(testConfig, mappings);

        // 3. Transfer data: Phase 1 Streaming & Staging
        String execId = "EXEC-FK-TEST-001";
        JobTelemetryResponse telem = xmlStreamingParserService.streamAndIngest(
                testConfig, fileRec, mappings, execId, 0
        );
        assertTrue(telem.getRecordsWritten() > 0, "Records should be written to Golden Source");

        // 4. Transfer data: Phase 2 Normalization into Canonical tables
        long canonicalCount = canonicalNormalizationService.normalizeAndUpsertCanonical(
                testConfig, fileRec, mappings, execId
        );
        assertTrue(canonicalCount > 0, "Canonical tables must be populated with records");

        // 5. Create Foreign Key Constraints using ingestion.json for all tables mentioned with FK
        List<String> createdConstraints = schemaProvisioningService.createForeignKeyConstraints(testConfig, mappings);
        assertNotNull(createdConstraints);
        assertEquals(12, createdConstraints.size(), "All 12 foreign key constraints must be created successfully");

        // 6. Verify Foreign Key Constraints in Database Metadata
        DataSource ds = dataSourceService.getOrCreateDataSource(testConfig);
        try (Connection conn = ds.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();

            // Verify country -> countrylist
            Map<String, String> countryFks = getImportedFks(meta, "country");
            assertTrue(countryFks.containsKey("countrylist_id"), "country must have FK on countrylist_id");
            assertEquals("countrylist", countryFks.get("countrylist_id").toLowerCase());

            // Verify address -> person & country
            Map<String, String> addressFks = getImportedFks(meta, "address");
            assertTrue(addressFks.containsKey("person_id"), "address must have FK on person_id");
            assertEquals("person", addressFks.get("person_id").toLowerCase());
            assertTrue(addressFks.containsKey("country_id"), "address must have FK on country_id");
            assertEquals("country", addressFks.get("country_id").toLowerCase());

            // Verify descriptionlist2 -> descriptionlist1
            Map<String, String> d2Fks = getImportedFks(meta, "descriptionlist2");
            assertTrue(d2Fks.containsKey("descriptionlist1_id"));
            assertEquals("descriptionlist1", d2Fks.get("descriptionlist1_id").toLowerCase());

            // Verify descriptionlist3 -> descriptionlist2
            Map<String, String> d3Fks = getImportedFks(meta, "descriptionlist3");
            assertTrue(d3Fks.containsKey("descriptionlist2_id"));
            assertEquals("descriptionlist2", d3Fks.get("descriptionlist2_id").toLowerCase());

            // Verify descriptionlist4 -> descriptionlist4
            Map<String, String> d4Fks = getImportedFks(meta, "descriptionlist4");
            assertTrue(d4Fks.containsKey("descriptionlist4_id"));
            assertEquals("descriptionlist4", d4Fks.get("descriptionlist4_id").toLowerCase());

            // Verify entity -> all 6 FKs
            Map<String, String> entityFks = getImportedFks(meta, "entity");
            assertTrue(entityFks.containsKey("descriptionlist1_id"));
            assertTrue(entityFks.containsKey("descriptionlist2_id"));
            assertTrue(entityFks.containsKey("descriptionlist3_id"));
            assertTrue(entityFks.containsKey("descriptionlist4_id"));
            assertTrue(entityFks.containsKey("country_id"));
            assertTrue(entityFks.containsKey("countrylist_id"));

            // 7. Test referential integrity enforcement:
            // Inserting an invalid child row with non-existent foreign key MUST fail
            try (Statement stmt = conn.createStatement()) {
                assertThrows(SQLException.class, () -> {
                    stmt.executeUpdate("INSERT INTO country (id, name, countrylist_id) VALUES (9999, 'Invalidland', 999999)");
                }, "Inserting non-existent parent FK must violate foreign key constraint");

                assertThrows(SQLException.class, () -> {
                    stmt.executeUpdate("INSERT INTO descriptionlist3 (id, name, descriptionlist2_id) VALUES (8888, 'InvalidDesc3', 999999)");
                }, "Inserting non-existent descriptionlist2_id into descriptionlist3 must violate foreign key constraint");
            }
        }
    }

    @Test
    void testSpringBatchTaskletExecutionAtEndOfTask() throws Exception {
        File xmlFile = new File("sample-data", "test.xml");
        List<FieldMapping> mappings = xmlSchemaDiscoveryService.generateIngestionJson(xmlFile.getAbsolutePath());

        // Provision tables & normalize data first
        FileHistoryRecord fileRec = auditGovernanceService.registerOrResolveFile(
                testConfig, xmlFile.getAbsolutePath(), "CANOPY_TEST", "VND-CANOPY", null, "TEST_USER"
        );
        schemaProvisioningService.provisionAllTables(testConfig, mappings);
        String execId = "EXEC-TASKLET-001";
        xmlStreamingParserService.streamAndIngest(testConfig, fileRec, mappings, execId, 0);
        canonicalNormalizationService.normalizeAndUpsertCanonical(testConfig, fileRec, mappings, execId);

        // Execute Spring Batch Tasklet step at the end of the task
        org.springframework.batch.core.JobExecution jobExec = dynamicBatchJobService.runForeignKeyConstraintTasklet(
                testConfig, mappings, execId, fileRec.getFileId(), "BATCH_USER"
        );

        assertNotNull(jobExec);
        assertEquals("COMPLETED", jobExec.getStatus().name(), "Spring Batch ForeignKeyConstraintTasklet job must complete successfully");

        // Verify that Foreign Keys are created and verified in database
        DataSource ds = dataSourceService.getOrCreateDataSource(testConfig);
        try (Connection conn = ds.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            Map<String, String> countryFks = getImportedFks(meta, "country");
            assertTrue(countryFks.containsKey("countrylist_id"), "country must have FK countrylist_id created by Tasklet");

            Map<String, String> addressFks = getImportedFks(meta, "address");
            assertTrue(addressFks.containsKey("person_id"), "address must have FK person_id created by Tasklet");
            assertTrue(addressFks.containsKey("country_id"), "address must have FK country_id created by Tasklet");
        }
    }

    @Test
    void testDirectForeignKeyConstraintTaskletExecution() throws Exception {
        File xmlFile = new File("sample-data", "test.xml");
        List<FieldMapping> mappings = xmlSchemaDiscoveryService.generateIngestionJson(xmlFile.getAbsolutePath());
        schemaProvisioningService.provisionAllTables(testConfig, mappings);

        com.bnpp.batch.ForeignKeyConstraintTasklet tasklet = new com.bnpp.batch.ForeignKeyConstraintTasklet(
                schemaProvisioningService,
                testConfig,
                mappings,
                "EXEC-DIRECT-TASKLET",
                "FILE-001",
                auditGovernanceService,
                "ADMIN"
        );

        org.springframework.batch.repeat.RepeatStatus status = tasklet.execute(null, null);
        assertEquals(org.springframework.batch.repeat.RepeatStatus.FINISHED, status);
        assertEquals(12, tasklet.getCreatedConstraints().size(), "Tasklet should return all 12 created constraints");
    }

    @Test
    void testForeignKeyCreationFromExplicitReferencesField() throws Exception {
        // Test explicitly creating FK constraint using "references": "descriptionlist2.id"
        List<FieldMapping> mappings = new ArrayList<>();

        // Parent table: descriptionlist2
        FieldMapping pPk = new FieldMapping();
        pPk.setTargetTable("descriptionlist2");
        pPk.setTargetColumn("id");
        pPk.setConstraintType("PK");
        mappings.add(pPk);

        FieldMapping pName = new FieldMapping();
        pName.setTargetTable("descriptionlist2");
        pName.setTargetColumn("name");
        pName.setConstraintType("NONE");
        mappings.add(pName);

        // Child table: descriptionlist3 referencing descriptionlist2.id
        FieldMapping cPk = new FieldMapping();
        cPk.setTargetTable("descriptionlist3");
        cPk.setTargetColumn("id");
        cPk.setConstraintType("PK");
        mappings.add(cPk);

        FieldMapping cFk = new FieldMapping();
        cFk.setTargetTable("descriptionlist3");
        cFk.setTargetColumn("descriptionlist2_id");
        cFk.setConstraintType("FK");
        cFk.setReferences("descriptionlist2.id");
        mappings.add(cFk);

        schemaProvisioningService.provisionAllTables(testConfig, mappings);
        List<String> created = schemaProvisioningService.createForeignKeyConstraints(testConfig, mappings);
        assertNotNull(created);
        assertEquals(1, created.size());

        DataSource ds = dataSourceService.getOrCreateDataSource(testConfig);
        try (Connection conn = ds.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            Map<String, String> fks = getImportedFks(meta, "descriptionlist3");
            assertTrue(fks.containsKey("descriptionlist2_id"));
            assertEquals("descriptionlist2", fks.get("descriptionlist2_id").toLowerCase());
        }
    }

    @Test
    void testForeignKeyFallbackWhenReferencesNullButColumnEndsWithId() throws Exception {
        // Test fallback heuristic where references is null, but targetColumn is descriptionlist2_id
        List<FieldMapping> mappings = new ArrayList<>();

        FieldMapping pPk = new FieldMapping();
        pPk.setTargetTable("descriptionlist2");
        pPk.setTargetColumn("id");
        pPk.setConstraintType("PK");
        mappings.add(pPk);

        FieldMapping cPk = new FieldMapping();
        cPk.setTargetTable("descriptionlist3");
        cPk.setTargetColumn("id");
        cPk.setConstraintType("PK");
        mappings.add(cPk);

        FieldMapping cFk = new FieldMapping();
        cFk.setTargetTable("descriptionlist3");
        cFk.setTargetColumn("descriptionlist2_id");
        cFk.setConstraintType("FK");
        cFk.setReferences(null); // Explicitly null to test fallback
        mappings.add(cFk);

        schemaProvisioningService.provisionAllTables(testConfig, mappings);
        List<String> created = schemaProvisioningService.createForeignKeyConstraints(testConfig, mappings);
        assertNotNull(created);
        assertEquals(1, created.size());

        DataSource ds = dataSourceService.getOrCreateDataSource(testConfig);
        try (Connection conn = ds.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            Map<String, String> fks = getImportedFks(meta, "descriptionlist3");
            assertTrue(fks.containsKey("descriptionlist2_id"));
            assertEquals("descriptionlist2", fks.get("descriptionlist2_id").toLowerCase());
        }
    }

    @Test
    void testJsonSerializationAndDeserializationOfReferences() throws Exception {
        String json = """
            [
              {
                "xmlField": "canopyapp/descriptionlists3/descriptionlist3/descriptionlist2_id",
                "targetTable": "descriptionlist3",
                "targetColumn": "descriptionlist2_id",
                "constraintType": "FK",
                "references": "descriptionlist2.id",
                "transform": "TO_INT"
              }
            ]
        """;

        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        List<FieldMapping> parsed = mapper.readValue(json, new com.fasterxml.jackson.core.type.TypeReference<List<FieldMapping>>() {});
        assertNotNull(parsed);
        assertEquals(1, parsed.size());
        assertEquals("descriptionlist2.id", parsed.get(0).getReferences());
        assertEquals("descriptionlist2", parsed.get(0).getForeignKeyTable());
        assertEquals("id", parsed.get(0).getForeignKeyColumn());

        String serialized = mapper.writeValueAsString(parsed);
        assertTrue(serialized.contains("\"references\":\"descriptionlist2.id\""));
    }

    @Test
    void testProvisionAllTablesWhenTablesAlreadyExistIgnored() throws Exception {
        File xmlFile = new File("sample-data", "test.xml");
        List<FieldMapping> mappings = xmlSchemaDiscoveryService.generateIngestionJson(xmlFile.getAbsolutePath());

        // First provisioning call creates all tables
        assertDoesNotThrow(() -> schemaProvisioningService.provisionAllTables(testConfig, mappings));

        // Second provisioning call should cleanly ignore existing tables and proceed without error
        assertDoesNotThrow(() -> schemaProvisioningService.provisionAllTables(testConfig, mappings));

        // Verify tables still exist
        DataSource ds = dataSourceService.getOrCreateDataSource(testConfig);
        try (Connection conn = ds.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            try (ResultSet rs = meta.getTables(null, null, "COUNTRY", null)) {
                assertTrue(rs.next(), "Table country must exist after multiple provisioning calls");
            }
        }
    }

    @Test
    void testRunJobCreatesDbConnectionAndTablesFromIngestionJson() throws Exception {
        File xmlFile = new File("sample-data", "test.xml");
        List<FieldMapping> mappings = xmlSchemaDiscoveryService.generateIngestionJson(xmlFile.getAbsolutePath());
        String ingestionJson = new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(mappings);

        JobLaunchRequest req = new JobLaunchRequest();
        req.setJobName("DirectRunJobTest-" + System.currentTimeMillis());
        req.setXmlFilePath(xmlFile.getAbsolutePath());
        req.setSourceXmlPath(xmlFile.getAbsolutePath());
        req.setIngestionJson(ingestionJson);
        req.setDbConfig(null); // Explicitly null to test automatic DB connection creation
        req.setSubmittedBy("admin");

        JobLaunchResponse submitResp = batchPipelineJobService.submitJob(req, "admin");
        assertNotNull(submitResp);
        assertNotNull(submitResp.getJobId());

        // Run the job directly
        JobLaunchResponse runResp = batchPipelineJobService.runJob(submitResp.getJobId(), "admin");
        assertNotNull(runResp);
        assertEquals("RUNNING", runResp.getStatus());

        // Verify DB config was automatically populated
        assertNotNull(req.getDbConfig());
        assertNotNull(req.getDbConfig().getUrl());

        // Wait up to 5 seconds for execution
        Thread.sleep(1500);

        // Verify tables were created
        DataSource ds = dataSourceService.getOrCreateDataSource(req.getDbConfig());
        try (Connection conn = ds.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            try (ResultSet rs = meta.getTables(null, null, "COUNTRY", null)) {
                assertTrue(rs.next(), "Country table should be created from ingestion.json");
            }
        }
    }

    @Test
    void testParentChildSameAttributeIdForeignKeyCreation() throws Exception {
        String xml = """
                <Records>
                    <Person id="101" status="active">
                        <name>Alice</name>
                        <Addresses>
                            <Address id="ADDR-1">
                                <street>100 Main St</street>
                            </Address>
                            <Address id="ADDR-2">
                                <street>200 Broadway</street>
                            </Address>
                        </Addresses>
                    </Person>
                    <Person id="102" status="active">
                        <name>Bob</name>
                        <Addresses>
                            <Address id="ADDR-3">
                                <street>300 Elm St</street>
                            </Address>
                        </Addresses>
                    </Person>
                </Records>
                """;
        File xmlFile = File.createTempFile("fk_same_attr_", ".xml");
        try (var fw = new java.io.FileWriter(xmlFile)) {
            fw.write(xml);
        }

        FieldMapping fkMapping = new FieldMapping("Records/Person/@id", "Address", "person_id", "FK", "NONE");
        fkMapping.setForeignKeyTable("Person");
        fkMapping.setForeignKeyColumn("id");

        List<FieldMapping> mappings = List.of(
                new FieldMapping("Records/Person/@id", "Person", "id", "PK", "NONE"),
                new FieldMapping("Records/Person/@status", "Person", "status", "NONE", "NONE"),
                new FieldMapping("Records/Person/name", "Person", "name", "NONE", "NONE"),
                new FieldMapping("Records/Person/Addresses/Address/@id", "Address", "id", "PK", "NONE"),
                fkMapping,
                new FieldMapping("Records/Person/Addresses/Address/street", "Address", "street", "NONE", "NONE")
        );

        schemaProvisioningService.provisionAllTables(testConfig, mappings);
        FileHistoryRecord fileRec = auditGovernanceService.registerOrResolveFile(
                testConfig, xmlFile.getAbsolutePath(), "FK_SAME_ATTR", "VND-FKATTR", null, "TEST_USER"
        );

        JobLaunchRequest req = new JobLaunchRequest();
        req.setJobId("JOB-FK-ATTR-" + System.currentTimeMillis());
        req.setDbConfig(testConfig);
        req.setXmlFilePath(xmlFile.getAbsolutePath());
        req.setMappings(mappings);
        req.setRecordRootElement("Person");
        req.setChunkSize(10);

        String execId = "EXEC-FK-ATTR-001";
        var exec = dynamicBatchJobService.launchSpringBatchIngestion(req, fileRec, mappings, execId);
        assertEquals("COMPLETED", exec.getStatus().name());

        // Create FK constraints via Tasklet
        var fkExec = dynamicBatchJobService.runForeignKeyConstraintTasklet(testConfig, mappings, execId, fileRec.getFileId(), "TEST_USER");
        assertEquals("COMPLETED", fkExec.getStatus().name());

        DataSource ds = dataSourceService.getOrCreateDataSource(testConfig);
        try (Connection conn = ds.getConnection();
             Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT id, person_id FROM address ORDER BY id")) {
                assertTrue(rs.next());
                assertEquals("ADDR-1", rs.getString("id"));
                assertEquals("101", rs.getString("person_id"), "person_id must be parent Person id 101, not ADDR-1");

                assertTrue(rs.next());
                assertEquals("ADDR-2", rs.getString("id"));
                assertEquals("101", rs.getString("person_id"), "person_id must be parent Person id 101, not ADDR-2");

                assertTrue(rs.next());
                assertEquals("ADDR-3", rs.getString("id"));
                assertEquals("102", rs.getString("person_id"), "person_id must be parent Person id 102, not ADDR-3");
            }

            Map<String, String> addressFks = getImportedFks(conn.getMetaData(), "address");
            assertTrue(addressFks.containsKey("person_id"), "FK constraint on address.person_id must be created");
            assertEquals("person", addressFks.get("person_id").toLowerCase());
        } finally {
            xmlFile.delete();
        }
    }

    @Test
    void testEndToEndSpringBatchAndForeignKeysOnTestXmlWithoutManualRoots() throws Exception {
        File xmlFile = new File("sample-data", "test.xml");
        assertTrue(xmlFile.exists(), "sample-data/test.xml must exist");

        List<FieldMapping> mappings = xmlSchemaDiscoveryService.generateIngestionJson(xmlFile.getAbsolutePath());
        schemaProvisioningService.provisionAllTables(testConfig, mappings);

        FileHistoryRecord fileRec = auditGovernanceService.registerOrResolveFile(
                testConfig, xmlFile.getAbsolutePath(), "CANOPY_AUTO", "VND-AUTO1", null, "TEST_USER"
        );

        JobLaunchRequest req = new JobLaunchRequest();
        req.setJobId("JOB-AUTO-TESTXML-" + System.currentTimeMillis());
        req.setDbConfig(testConfig);
        req.setXmlFilePath(xmlFile.getAbsolutePath());
        req.setMappings(mappings);
        req.setChunkSize(50);

        String execId = "EXEC-AUTO-TESTXML-001";
        var exec = dynamicBatchJobService.launchSpringBatchIngestion(req, fileRec, mappings, execId);
        assertEquals("COMPLETED", exec.getStatus().name());

        canonicalNormalizationService.normalizeAndUpsertCanonical(testConfig, fileRec, mappings, execId);

        var fkExec = dynamicBatchJobService.runForeignKeyConstraintTasklet(testConfig, mappings, execId, fileRec.getFileId(), "TEST_USER");
        assertEquals("COMPLETED", fkExec.getStatus().name());

        DataSource ds = dataSourceService.getOrCreateDataSource(testConfig);
        try (Connection conn = ds.getConnection()) {
            // Verify address.person_id ONLY has values that exist in person.id
            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM address a LEFT JOIN person p ON a.person_id = p.id WHERE p.id IS NULL")) {
                assertTrue(rs.next());
                assertEquals(0, rs.getInt(1), "No orphan person_id values should exist in address");
            }

            Map<String, String> addressFks = getImportedFks(conn.getMetaData(), "address");
            assertTrue(addressFks.containsKey("person_id"), "address.person_id FK must be created");
            assertTrue(addressFks.containsKey("country_id"), "address.country_id FK must be created");
        }
    }

    @Test
    void testEndToEndSpringBatchAndForeignKeysOnTesterXml() throws Exception {
        File xmlFile = new File("uploads", "tester.xml");
        assertTrue(xmlFile.exists(), "uploads/tester.xml must exist");

        List<FieldMapping> mappings = xmlSchemaDiscoveryService.generateIngestionJson(xmlFile.getAbsolutePath());
        schemaProvisioningService.provisionAllTables(testConfig, mappings);

        FileHistoryRecord fileRec = auditGovernanceService.registerOrResolveFile(
                testConfig, xmlFile.getAbsolutePath(), "ORG_AUTO", "VND-AUTO2", null, "TEST_USER"
        );

        JobLaunchRequest req = new JobLaunchRequest();
        req.setJobId("JOB-AUTO-TESTER-" + System.currentTimeMillis());
        req.setDbConfig(testConfig);
        req.setXmlFilePath(xmlFile.getAbsolutePath());
        req.setMappings(mappings);
        req.setChunkSize(50);

        String execId = "EXEC-AUTO-TESTER-001";
        var exec = dynamicBatchJobService.launchSpringBatchIngestion(req, fileRec, mappings, execId);
        assertEquals("COMPLETED", exec.getStatus().name());

        canonicalNormalizationService.normalizeAndUpsertCanonical(testConfig, fileRec, mappings, execId);

        var fkExec = dynamicBatchJobService.runForeignKeyConstraintTasklet(testConfig, mappings, execId, fileRec.getFileId(), "TEST_USER");
        assertEquals("COMPLETED", fkExec.getStatus().name());

        DataSource ds = dataSourceService.getOrCreateDataSource(testConfig);
        try (Connection conn = ds.getConnection()) {
            Map<String, String> empFks = getImportedFks(conn.getMetaData(), "employee");
            assertTrue(empFks.containsKey("department_code"), "employee.department_code FK must be created");
            assertEquals("department", empFks.get("department_code").toLowerCase());

            Map<String, String> skillFks = getImportedFks(conn.getMetaData(), "skill");
            assertTrue(skillFks.containsKey("employee_id"), "skill.employee_id FK must be created");
            assertEquals("employee", skillFks.get("employee_id").toLowerCase());
        }
    }

    @Test
    void testChildTagCountMatchesExactXmlCountWithoutMultiplication() throws Exception {
        String xml = """
                <Records>
                    <Person id="101">
                        <name>Alice</name>
                        <Addresses>
                            <Address>
                                <Location lat="12.97" lon="77.59"/>
                                <Contact phone="555-0001"/>
                            </Address>
                            <Address>
                                <Location lat="13.08" lon="80.27"/>
                                <Contact phone="555-0002"/>
                            </Address>
                        </Addresses>
                    </Person>
                </Records>
                """;
        File xmlFile = File.createTempFile("child_count_", ".xml");
        try (var fw = new java.io.FileWriter(xmlFile)) {
            fw.write(xml);
        }

        FieldMapping addrPk = new FieldMapping("autogenerated", "PersonAddress", "id", "PK", "NONE");
        FieldMapping addrFk = new FieldMapping("Records/Person/@id", "PersonAddress", "person_id", "FK", "NONE");
        addrFk.setForeignKeyTable("Person");
        addrFk.setForeignKeyColumn("id");

        List<FieldMapping> mappings = List.of(
                new FieldMapping("Records/Person/@id", "Person", "id", "PK", "NONE"),
                new FieldMapping("Records/Person/name", "Person", "name", "NONE", "NONE"),
                addrPk,
                addrFk,
                new FieldMapping("Records/Person/Addresses/Address/Location/@lat", "PersonAddress", "lat", "NONE", "NONE"),
                new FieldMapping("Records/Person/Addresses/Address/Contact/@phone", "PersonAddress", "phone", "NONE", "NONE")
        );

        schemaProvisioningService.provisionAllTables(testConfig, mappings);
        FileHistoryRecord fileRec = auditGovernanceService.registerOrResolveFile(
                testConfig, xmlFile.getAbsolutePath(), "CHILD_COUNT", "VND-CC", null, "TEST_USER"
        );

        JobLaunchRequest req = new JobLaunchRequest();
        req.setJobId("JOB-CHILD-COUNT-" + System.currentTimeMillis());
        req.setDbConfig(testConfig);
        req.setXmlFilePath(xmlFile.getAbsolutePath());
        req.setMappings(mappings);
        req.setRecordRootElement("Person");
        req.setChunkSize(10);

        String execId = "EXEC-CHILD-COUNT-001";
        var exec = dynamicBatchJobService.launchSpringBatchIngestion(req, fileRec, mappings, execId);
        assertEquals("COMPLETED", exec.getStatus().name());

        DataSource ds = dataSourceService.getOrCreateDataSource(testConfig);
        try (Connection conn = ds.getConnection();
             Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM gs_personaddress")) {
                assertTrue(rs.next());
                assertEquals(2, rs.getInt(1), "2 <Address> tags in XML must produce exactly 2 rows in gs_personaddress, not 4 or 8");
            }
            try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM personaddress")) {
                assertTrue(rs.next());
                assertEquals(2, rs.getInt(1), "2 <Address> tags in XML must produce exactly 2 rows in personaddress, not 4 or 8");
            }
        } finally {
            xmlFile.delete();
        }
    }

    @Test
    void testNoCrossEntityPollutionBetweenPersonCountryAndEntityCountry() throws Exception {
        String xml = """
                <PFA>
                    <Records>
                        <Person id="100001">
                            <Gender>Male</Gender>
                            <CountryDetails>
                                <Country CountryType="Citizenship">
                                    <CountryValue Code="CY"/>
                                </Country>
                                <Country CountryType="Resident of">
                                    <CountryValue Code="AE"/>
                                </Country>
                            </CountryDetails>
                        </Person>
                        <Person id="100002">
                            <Gender>Female</Gender>
                            <CountryDetails>
                                <Country CountryType="Citizenship">
                                    <CountryValue Code="IN"/>
                                </Country>
                            </CountryDetails>
                        </Person>
                    </Records>
                </PFA>
                """;
        File xmlFile = File.createTempFile("pfa_cross_entity_", ".xml");
        try (var fw = new java.io.FileWriter(xmlFile)) {
            fw.write(xml);
        }

        FieldMapping pcFk = new FieldMapping("PFA/Records/Person/@id", "PersonCountry", "person_id", "FK", "NONE");
        pcFk.setForeignKeyTable("Person");
        pcFk.setForeignKeyColumn("id");

        FieldMapping ecFk = new FieldMapping("PFA/Records/Entity/@id", "EntityCountry", "entity_id", "FK", "NONE");
        ecFk.setForeignKeyTable("Entity");
        ecFk.setForeignKeyColumn("id");

        List<FieldMapping> mappings = List.of(
                new FieldMapping("PFA/Records/Person/@id", "Person", "id", "PK", "NONE"),
                new FieldMapping("PFA/Records/Person/Gender", "Person", "gender", "NONE", "NONE"),
                new FieldMapping("autogenerated", "PersonCountry", "id", "PK", "NONE"),
                pcFk,
                new FieldMapping("PFA/Records/Person/CountryDetails/Country/@CountryType", "PersonCountry", "country_type", "NONE", "NONE"),
                new FieldMapping("PFA/Records/Person/CountryDetails/Country/CountryValue/@Code", "PersonCountry", "country_code", "NONE", "NONE"),
                new FieldMapping("PFA/Records/Entity/@id", "Entity", "id", "PK", "NONE"),
                new FieldMapping("PFA/Records/Entity/ActiveStatus", "Entity", "active_status", "NONE", "NONE"),
                new FieldMapping("autogenerated", "EntityCountry", "id", "PK", "NONE"),
                ecFk,
                new FieldMapping("PFA/Records/Entity/CountryDetails/Country/@CountryType", "EntityCountry", "country_type", "NONE", "NONE"),
                new FieldMapping("PFA/Records/Entity/CountryDetails/Country/CountryValue/@Code", "EntityCountry", "country_code", "NONE", "NONE")
        );

        schemaProvisioningService.provisionAllTables(testConfig, mappings);
        FileHistoryRecord fileRec = auditGovernanceService.registerOrResolveFile(
                testConfig, xmlFile.getAbsolutePath(), "PFA_CROSS", "VND-PFAC", null, "TEST_USER"
        );

        JobLaunchRequest req = new JobLaunchRequest();
        req.setJobId("JOB-PFA-CROSS-" + System.currentTimeMillis());
        req.setDbConfig(testConfig);
        req.setXmlFilePath(xmlFile.getAbsolutePath());
        req.setMappings(mappings);
        req.setChunkSize(10);

        String execId = "EXEC-PFA-CROSS-001";
        var exec = dynamicBatchJobService.launchSpringBatchIngestion(req, fileRec, mappings, execId);
        assertEquals("COMPLETED", exec.getStatus().name());

        canonicalNormalizationService.normalizeAndUpsertCanonical(testConfig, fileRec, mappings, execId);

        var fkExec = dynamicBatchJobService.runForeignKeyConstraintTasklet(testConfig, mappings, execId, fileRec.getFileId(), "TEST_USER");
        assertEquals("COMPLETED", fkExec.getStatus().name());

        DataSource ds = dataSourceService.getOrCreateDataSource(testConfig);
        try (Connection conn = ds.getConnection();
             Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM personcountry")) {
                assertTrue(rs.next());
                assertEquals(3, rs.getInt(1), "personcountry should have 3 rows from Person");
            }
            try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM entity")) {
                assertTrue(rs.next());
                assertEquals(0, rs.getInt(1), "entity table should be empty");
            }
            try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM entitycountry")) {
                assertTrue(rs.next());
                assertEquals(0, rs.getInt(1), "entitycountry MUST be empty when XML has no <Entity> records");
            }

            Map<String, String> pcFks = getImportedFks(conn.getMetaData(), "personcountry");
            assertTrue(pcFks.containsKey("person_id"));
            Map<String, String> ecFks = getImportedFks(conn.getMetaData(), "entitycountry");
            assertTrue(ecFks.containsKey("entity_id"));
        } finally {
            xmlFile.delete();
        }
    }

    @Test
    void testBothPersonAndEntityWithNestedCountryDetailsAndEntityFk() throws Exception {
        String xml = """
                <PFA>
                    <CountryList>
                        <CountryName code="CY" name="Cyprus"/>
                        <CountryName code="AE" name="UAE"/>
                        <CountryName code="US" name="USA"/>
                    </CountryList>
                    <Records>
                        <Person id="100001">
                            <Gender>Male</Gender>
                            <CountryDetails>
                                <Country CountryType="Citizenship">
                                    <CountryValue Code="CY"/>
                                </Country>
                                <Country CountryType="Resident of">
                                    <CountryValue Code="AE"/>
                                </Country>
                            </CountryDetails>
                        </Person>
                        <Entity id="200001" primary_country="US">
                            <ActiveStatus>Active</ActiveStatus>
                            <CountryDetails>
                                <Country CountryType="Registration">
                                    <CountryValue Code="US"/>
                                </Country>
                            </CountryDetails>
                        </Entity>
                    </Records>
                </PFA>
                """;
        File xmlFile = File.createTempFile("pfa_both_", ".xml");
        try (var fw = new java.io.FileWriter(xmlFile)) {
            fw.write(xml);
        }

        FieldMapping pcFk = new FieldMapping("PFA/Records/Person/@id", "PersonCountry", "person_id", "FK", "NONE");
        pcFk.setForeignKeyTable("Person");
        pcFk.setForeignKeyColumn("id");

        FieldMapping ecFk = new FieldMapping("PFA/Records/Entity/@id", "EntityCountry", "entity_id", "FK", "NONE");
        ecFk.setForeignKeyTable("Entity");
        ecFk.setForeignKeyColumn("id");

        FieldMapping entityCountryFk = new FieldMapping("PFA/Records/Entity/@primary_country", "Entity", "primary_country", "FK", "NONE");
        entityCountryFk.setForeignKeyTable("CountryName");
        entityCountryFk.setForeignKeyColumn("code");

        List<FieldMapping> mappings = List.of(
                new FieldMapping("PFA/CountryList/CountryName/@code", "CountryName", "code", "PK", "NONE"),
                new FieldMapping("PFA/CountryList/CountryName/@name", "CountryName", "name", "NONE", "NONE"),
                new FieldMapping("PFA/Records/Person/@id", "Person", "id", "PK", "NONE"),
                new FieldMapping("PFA/Records/Person/Gender", "Person", "gender", "NONE", "NONE"),
                new FieldMapping("autogenerated", "PersonCountry", "id", "PK", "NONE"),
                pcFk,
                new FieldMapping("PFA/Records/Person/CountryDetails/Country/@CountryType", "PersonCountry", "country_type", "NONE", "NONE"),
                new FieldMapping("PFA/Records/Person/CountryDetails/Country/CountryValue/@Code", "PersonCountry", "country_code", "NONE", "NONE"),
                new FieldMapping("PFA/Records/Entity/@id", "Entity", "id", "PK", "NONE"),
                new FieldMapping("PFA/Records/Entity/ActiveStatus", "Entity", "active_status", "NONE", "NONE"),
                entityCountryFk,
                new FieldMapping("autogenerated", "EntityCountry", "id", "PK", "NONE"),
                ecFk,
                new FieldMapping("PFA/Records/Entity/CountryDetails/Country/@CountryType", "EntityCountry", "country_type", "NONE", "NONE"),
                new FieldMapping("PFA/Records/Entity/CountryDetails/Country/CountryValue/@Code", "EntityCountry", "country_code", "NONE", "NONE")
        );

        schemaProvisioningService.provisionAllTables(testConfig, mappings);
        FileHistoryRecord fileRec = auditGovernanceService.registerOrResolveFile(
                testConfig, xmlFile.getAbsolutePath(), "PFA_BOTH", "VND-PFAB", null, "TEST_USER"
        );

        JobLaunchRequest req = new JobLaunchRequest();
        req.setJobId("JOB-PFA-BOTH-" + System.currentTimeMillis());
        req.setDbConfig(testConfig);
        req.setXmlFilePath(xmlFile.getAbsolutePath());
        req.setMappings(mappings);
        req.setChunkSize(10);

        String execId = "EXEC-PFA-BOTH-001";
        var exec = dynamicBatchJobService.launchSpringBatchIngestion(req, fileRec, mappings, execId);
        assertEquals("COMPLETED", exec.getStatus().name());

        canonicalNormalizationService.normalizeAndUpsertCanonical(testConfig, fileRec, mappings, execId);

        var fkExec = dynamicBatchJobService.runForeignKeyConstraintTasklet(testConfig, mappings, execId, fileRec.getFileId(), "TEST_USER");
        assertEquals("COMPLETED", fkExec.getStatus().name());

        DataSource ds = dataSourceService.getOrCreateDataSource(testConfig);
        try (Connection conn = ds.getConnection();
             Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM person")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt(1));
            }
            try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM personcountry")) {
                assertTrue(rs.next());
                assertEquals(2, rs.getInt(1));
            }
            try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM entity")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt(1), "entity table must have 1 row (200001)");
            }
            try (ResultSet rs = stmt.executeQuery("SELECT entity_id, country_code FROM entitycountry")) {
                assertTrue(rs.next());
                assertEquals("200001", rs.getString("entity_id"));
                assertEquals("US", rs.getString("country_code"));
                assertFalse(rs.next(), "entitycountry must have exactly 1 row from Entity");
            }
        } finally {
            xmlFile.delete();
        }
    }

    private Map<String, String> getImportedFks(DatabaseMetaData meta, String tableName) throws SQLException {
        Map<String, String> map = new HashMap<>();
        for (String t : List.of(tableName, tableName.toUpperCase(), tableName.toLowerCase())) {
            try (ResultSet rs = meta.getImportedKeys(null, null, t)) {
                while (rs.next()) {
                    String fkCol = rs.getString("FKCOLUMN_NAME").toLowerCase();
                    String pkTable = rs.getString("PKTABLE_NAME").toLowerCase();
                    map.put(fkCol, pkTable);
                }
            }
        }
        return map;
    }
}
