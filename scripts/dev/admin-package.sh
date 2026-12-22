# Shared by the development entry point and J57.1, which runs two commands
# against a single successful build of the packaged reactor.
build_admin_package() {
  local repo_root="$1"
  shift
  "$repo_root/scripts/dev/mvn21.sh" -B -ntp -pl admin -am "$@" package >&2
}

# The caller runs this as its final action or in a command substitution.
run_packaged_admin_command() {
  local repo_root="$1" build_package="$2"
  shift 2
  local admin_command jdk_home admin_jar classpath_file dependencies module
  admin_command="${1:-}"
  case "$admin_command" in
    io.etcdhbase.admin.InitializeTablesCommand|\
    io.etcdhbase.admin.M3InitializeTablesCommand|\
    io.etcdhbase.admin.backup.BackupPlanCommand|\
    io.etcdhbase.admin.backup.BackupStatusCommand|\
    io.etcdhbase.admin.backup.BackupSnapshotExportCommand|\
    io.etcdhbase.admin.BackupRestoreImportCommand)
      shift ;;
    *) printf '%s\n' 'Unknown admin command.' >&2; exit 2 ;;
  esac

  jdk_home="${ETCD_HBASE_JDK21_HOME:-}"
  if [[ -z "$jdk_home" ]]; then
    printf '%s\n' 'Set ETCD_HBASE_JDK21_HOME to the pinned Temurin JDK 21 home.' >&2
    exit 2
  fi
  JAVA_HOME="$(cd "$jdk_home" && pwd -P)" || exit $?
  export JAVA_HOME

  if [[ "$build_package" == true ]]; then
    build_admin_package "$repo_root" || exit $?
  fi

  admin_jar="$repo_root/admin/target/admin-0.1.0-SNAPSHOT.jar"
  classpath_file="$repo_root/admin/target/j05-runtime-classpath.txt"
  if [[ ! -s "$admin_jar" || ! -s "$classpath_file" ]]; then
    printf '%s\n' 'Packaged admin runtime or its dependency classpath is missing.' >&2
    exit 1
  fi
  dependencies="$(<"$classpath_file")"
  if [[ "$dependencies" == *'/target/classes'* || "$dependencies" == *'/target/test-classes'* \
     || "$dependencies" == *'-tests.jar'* || "$dependencies" == *'protobuf-java-2.5.0.jar'* ]]; then
    printf '%s\n' 'Admin runtime classpath contains development, fixture or legacy server artifacts.' >&2
    exit 1
  fi
  for module in core spi hbase; do
    if [[ "$dependencies" != *"/$module-0.1.0-SNAPSHOT.jar"* ]]; then
      printf 'Admin runtime is missing a packaged module: %s\n' "$module" >&2
      exit 1
    fi
  done
  exec "$JAVA_HOME/bin/java" -cp "$admin_jar:$dependencies" "$admin_command" "$@"
}
