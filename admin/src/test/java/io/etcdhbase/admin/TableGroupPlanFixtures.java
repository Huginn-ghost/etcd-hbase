package io.etcdhbase.admin;

import com.fasterxml.jackson.databind.node.ObjectNode;

final class TableGroupPlanFixtures {
  private TableGroupPlanFixtures() {}

  static TableGroupInitializationPlan plan(String filename, boolean results) throws Exception {
    ObjectNode tree = InitializationFixtures.example(filename, "m3_plan");
    if (results) {
      ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
      ((ObjectNode) group.get("system_table")).withArray("record_categories").add("RESULT");
    }
    return TableGroupPlanFactory.create(InitializationFixtures.load(tree), "local", null);
  }
}
