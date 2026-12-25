package com.modcron.bridge.protocol;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaFileObject;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Test;

/**
 * Every doc comment of this module stands on a declaration. The build fails on one that does not
 * ({@code -Xlint:dangling-doc-comments} with {@code -Werror}), but javac's lint can miss one while an
 * annotation processor (Error Prone here) is at work. So this test compiles the sources again,
 * without a processor, and fails on each doc comment that is attached to nothing.
 */
class DocCommentsAttachedTest {
  @Test
  void everyDocCommentStandsOnADeclaration() throws Exception {
    List<Path> sources;
    try (Stream<Path> main = Files.walk(Path.of("src/main/java"));
        Stream<Path> test = Files.walk(Path.of("src/test/java"))) {
      sources = Stream.concat(main, test).filter(p -> p.toString().endsWith(".java")).toList();
    }
    var javac = ToolProvider.getSystemJavaCompiler();
    var found = new DiagnosticCollector<JavaFileObject>();
    try (var files = javac.getStandardFileManager(null, null, null)) {
      var options =
          List.of(
              "-proc:none",
              "-implicit:none",
              "-Xlint:dangling-doc-comments",
              "-Xmaxwarns",
              "1000",
              "-d",
              Files.createTempDirectory("doc-comments").toString(),
              "-classpath",
              System.getProperty("java.class.path"));
      boolean compiled =
          javac
              .getTask(null, files, found, options, null, files.getJavaFileObjectsFromPaths(sources))
              .call();
      assertThat(compiled).as("compiled: " + found.getDiagnostics()).isTrue();
    }
    assertThat(found.getDiagnostics())
        .filteredOn(d -> "compiler.warn.dangling.doc.comment".equals(d.getCode()))
        .extracting(d -> d.getSource().getName() + ":" + d.getLineNumber())
        .isEmpty();
  }
}
