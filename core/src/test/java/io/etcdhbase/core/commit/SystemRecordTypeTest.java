package io.etcdhbase.core.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.HashSet;
import org.junit.jupiter.api.Test;

class SystemRecordTypeTest {
  @Test
  void maintenanceAlarmUsesItsReservedStableRecordNumber() {
    assertEquals(35, SystemRecordType.MAINTENANCE_ALARM.id());
    assertEquals(SystemRecordType.MAINTENANCE_ALARM, SystemRecordType.fromId(35));
    var ids = Arrays.stream(SystemRecordType.values()).map(SystemRecordType::id).toList();
    assertEquals(ids.size(), new HashSet<>(ids).size());
  }
}
