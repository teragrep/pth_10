/*
 * Teragrep Data Processing Language (DPL) translator for Apache Spark (pth_10)
 * Copyright (C) 2019-2026 Suomen Kanuuna Oy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 *
 *
 * Additional permission under GNU Affero General Public License version 3
 * section 7
 *
 * If you modify this Program, or any covered work, by linking or combining it
 * with other code, such other code is not for that reason alone subject to any
 * of the requirements of the GNU Affero GPL version 3 as long as this Program
 * is the same Program as licensed from Suomen Kanuuna Oy without any additional
 * modifications.
 *
 * Supplemented terms under GNU Affero General Public License version 3
 * section 7
 *
 * Origin of the software must be attributed to Suomen Kanuuna Oy. Any modified
 * versions must be marked as "Modified version of" The Program.
 *
 * Names of the licensors and authors may not be used for publicity purposes.
 *
 * No rights are granted for use of trade names, trademarks, or service marks
 * which are in The Program if any.
 *
 * Licensee must indemnify licensors and authors for any liability that these
 * contractual assumptions impose on licensors and authors.
 *
 * To the extent this program is licensed as part of the Commercial versions of
 * Teragrep, the applicable Commercial License may apply to this file if you as
 * a licensee so wish it.
 */
package com.teragrep.pth_10;

import com.teragrep.pth_03.antlr.DPLLexer;
import com.teragrep.pth_03.antlr.DPLParser;
import com.teragrep.pth_03.shaded.org.antlr.v4.runtime.CharStreams;
import com.teragrep.pth_03.shaded.org.antlr.v4.runtime.CommonTokenStream;
import com.teragrep.pth_10.executor.DPLErrorListenerImpl;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class DPLErrorListenerTest {

    @Test
    public void invalidQueryTest() { // should throw IllegalStateException, no NPEs
        final DPLLexer lexer = new DPLLexer(CharStreams.fromString("| eval a=eval bc]"));
        lexer.addErrorListener(new DPLErrorListenerImpl("Lexer", "QueryId"));
        final DPLParser parser = new DPLParser(new CommonTokenStream(lexer));
        parser.addErrorListener(new DPLErrorListenerImpl("Parser", "QueryId"));

        final IllegalStateException e = Assertions.assertThrows(IllegalStateException.class, parser::root);
        Assertions
                .assertEquals(
                        "Parser failure on line 1, column 9.\n"
                                + "Following part of the query has incorrect syntax: 'eval'\n"
                                + "Please check that the query is written correctly. Otherwise, please report this error and include the query used and this error.",
                        e.getMessage()
                );
    }

    @Test
    public void lexerFailureTest() {
        final DPLLexer lexer = new DPLLexer(CharStreams.fromString("| eval a=123 | timetsart"));
        lexer.addErrorListener(new DPLErrorListenerImpl("Lexer", "QueryId"));
        final DPLParser parser = new DPLParser(new CommonTokenStream(lexer));
        parser.addErrorListener(new DPLErrorListenerImpl("Parser", "QueryId"));

        final IllegalStateException e = Assertions.assertThrows(IllegalStateException.class, parser::root);
        Assertions
                .assertEquals(
                        "Lexer failure on line 1, column 15.\n"
                                + "Following part of the query has incorrect syntax: 'timet'\n"
                                + "Please check that the query is written correctly. Otherwise, please report this error and include the query used and this error.",
                        e.getMessage()
                );
    }

    @Test
    public void parserFailureTest() {
        final DPLLexer lexer = new DPLLexer(CharStreams.fromString("| eval a=123 | timechart span=1d"));
        lexer.addErrorListener(new DPLErrorListenerImpl("Lexer", "QueryId"));
        final DPLParser parser = new DPLParser(new CommonTokenStream(lexer));
        parser.addErrorListener(new DPLErrorListenerImpl("Parser", "QueryId"));

        final IllegalStateException e = Assertions.assertThrows(IllegalStateException.class, parser::root);
        Assertions
                .assertEquals(
                        "Parser failure on line 1, column 32.\n"
                                + "Unexpected end of query, an expression or argument may be incomplete\n"
                                + "Please check that the query is written correctly. Otherwise, please report this error and include the query used and this error.",
                        e.getMessage()
                );
    }
}
