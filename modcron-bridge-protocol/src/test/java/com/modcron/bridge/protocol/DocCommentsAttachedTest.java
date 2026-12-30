package com.modcron.bridge.protocol;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaFileObject;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledForJreRange;
import org.junit.jupiter.api.condition.JRE;

/**
 * Every doc comment of this module stands on a declaration. The build fails on one that does not
 * ({@code -Xlint:dangling-doc-comments}, and {@code failOnWarning} makes a warning an error), but javac's lint
 * flags a doc comment only when another doc comment follows it, and can miss one while annotation processors are
 * at work (Error Prone here). So this test does two things: it compiles the sources again, without a
 * processor, and fails on each doc comment that is attached to nothing; and it scans each source for a doc comment
 * that is followed by a closing brace, which the lint never flags.
 */
class DocCommentsAttachedTest {
  // javac has the dangling-doc-comments lint from Java 23
  @Test
  @EnabledForJreRange(min = JRE.JAVA_23)
  void everyDocCommentStandsOnADeclaration() throws Exception {
    List<Path> sources = sources();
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

  @Test
  void noDocCommentIsFollowedByAClosingBrace() throws Exception {
    List<String> found = new ArrayList<>();
    for (Path source : sources()) {
      for (int line : docCommentsBeforeAClosingBrace(Files.readString(source))) {
        found.add(source + ":" + line);
      }
    }
    assertThat(found).isEmpty();
  }

  private static List<Path> sources() throws IOException {
    try (Stream<Path> main = Files.walk(Path.of("src/main/java"));
        Stream<Path> test = Files.walk(Path.of("src/test/java"))) {
      return Stream.concat(main, test).filter(p -> p.toString().endsWith(".java")).toList();
    }
  }

  /**
   * {@return the lines of the doc comments whose next token is a closing brace} A comment-aware scan: text
   * inside strings, text blocks, characters and other comments is never taken for a comment.
   *
   * @param text a Java source
   */
  static List<Integer> docCommentsBeforeAClosingBrace(String text) {
    List<Integer> lines = new ArrayList<>();
    int i = 0;
    int line = 1;
    int n = text.length();
    while (i < n) {
      char c = text.charAt(i);
      if (c == '\n') {
        line++;
        i++;
      } else if (text.startsWith("//", i)) {
        while (i < n && text.charAt(i) != '\n') {
          i++;
        }
      } else if (text.startsWith("/*", i)) {
        boolean doc = text.startsWith("/**", i) && !text.startsWith("/**/", i);
        int startLine = line;
        int end = text.indexOf("*/", i + 2);
        end = end < 0 ? n : end + 2;
        line += (int) text.substring(i, end).chars().filter(ch -> ch == '\n').count();
        i = end;
        if (doc && nextTokenIsAClosingBrace(text, i)) {
          lines.add(startLine);
        }
      } else if (text.startsWith("\"\"\"", i)) {
        int end = i + 3;
        while (end < n && !(text.startsWith("\"\"\"", end) && text.charAt(end - 1) != '\\')) {
          if (text.charAt(end) == '\n') {
            line++;
          }
          end++;
        }
        i = Math.min(n, end + 3);
      } else if (c == '"' || c == '\'') {
        i++;
        while (i < n && text.charAt(i) != c && text.charAt(i) != '\n') {
          i += text.charAt(i) == '\\' ? 2 : 1;
        }
        i++;
      } else {
        i++;
      }
    }
    return lines;
  }

  private static boolean nextTokenIsAClosingBrace(String text, int from) {
    int i = from;
    int n = text.length();
    while (i < n) {
      if (Character.isWhitespace(text.charAt(i))) {
        i++;
      } else if (text.startsWith("//", i)) {
        while (i < n && text.charAt(i) != '\n') {
          i++;
        }
      } else if (text.startsWith("/*", i)) {
        int end = text.indexOf("*/", i + 2);
        i = end < 0 ? n : end + 2;
      } else {
        return text.charAt(i) == '}';
      }
    }
    return false;
  }
}
