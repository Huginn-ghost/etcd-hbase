package io.etcdhbase.core.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Arrays;
import java.util.HashSet;
import org.junit.jupiter.api.Test;

class SystemRecordTypeTest {
  @Test
  void j54RecordTypesUseTheirReservedStableNumbers() {
    assertEquals(33, SystemRecordType.MEMBER_DIRECTORY_ROOT.id());
    assertEquals(SystemRecordType.MEMBER_DIRECTORY_ROOT,
        SystemRecordType.fromId(33));
    assertEquals(34, SystemRecordType.MEMBER_DIRECTORY_PAGE.id());
    assertEquals(SystemRecordType.MEMBER_DIRECTORY_PAGE,
        SystemRecordType.fromId(34));
    assertEquals(35, SystemRecordType.MAINTENANCE_ALARM.id());
    assertEquals(SystemRecordType.MAINTENANCE_ALARM, SystemRecordType.fromId(35));
    assertEquals(36, SystemRecordType.DEPLOYMENT_BINDING.id());
    assertEquals(SystemRecordType.DEPLOYMENT_BINDING, SystemRecordType.fromId(36));
    var ids = Arrays.stream(SystemRecordType.values()).map(SystemRecordType::id).toList();
    assertEquals(ids.size(), new HashSet<>(ids).size());
  }

  @Test
  void rejectsUnknownStableNumbers() {
    assertThrows(IllegalArgumentException.class, () -> SystemRecordType.fromId(32));
    assertThrows(IllegalArgumentException.class, () -> SystemRecordType.fromId(37));
  }
}
