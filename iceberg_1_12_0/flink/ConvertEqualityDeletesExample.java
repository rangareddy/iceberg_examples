// Feature 3: Flink ConvertEqualityDeletes (experimental in Iceberg 1.12.0). Not run: it needs a Flink cluster.
// The target table must be format version 3. The IcebergSink writes data files and equality deletes to the
// staging branch; the task resolves the deletes with a primary-key index kept in Flink state and commits the
// data files plus deletion vectors to the target branch.
//
// Builder methods verified against the apache-iceberg-1.12.0 source:
//   stagingBranch, targetBranch, equalityFieldColumns (this class)
//   scheduleOnEqDeleteFileCount, parallelism (MaintenanceTaskBuilder)
//   forTable(env, tableLoader), uidSuffix, add, append (TableMaintenance.Builder)
TableMaintenance.forTable(env, tableLoader)
    .uidSuffix("iceberg-maintenance")
    .add(ConvertEqualityDeletes.builder()
        .stagingBranch("staging")
        .equalityFieldColumns(ImmutableList.of("id"))   // the columns your writer uses
        .scheduleOnEqDeleteFileCount(10)
        .parallelism(4))
    .append();
