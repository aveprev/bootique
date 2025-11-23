/*
 * Licensed to ObjectStyle LLC under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ObjectStyle LLC licenses
 * this file to you under the Apache License, Version 2.0 (the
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

package io.bootique.config.jackson.parser;

import io.bootique.jackson.JacksonService;
import io.bootique.resource.ResourceFactory;
import org.junit.jupiter.api.Test;

import java.net.MalformedURLException;
import java.net.URL;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

public class MultiFormatJsonNodeParserTest {

    ConfigurationFormatParser jsonParser = new JsonConfigurationFormatParser(mock(JacksonService.class));
    ConfigurationFormatParser yamlParser = new YamlConfigurationFormatParser(mock(JacksonService.class));

    private Set<ConfigurationFormatParser> createParsersSet() {
        return new HashSet<>(Arrays.asList(jsonParser, yamlParser));
    }

    @Test
    public void parserForUrl() throws MalformedURLException {
        MultiFormatJsonNodeParser parser = new MultiFormatJsonNodeParser(createParsersSet());

        assertSame(jsonParser, parser.parserForUrl(new URL("http://example.org/test.json"), ""));
        assertSame(jsonParser, parser.parserForUrl(new URL("http://example.org/test"), "application/json"));
        assertSame(jsonParser, parser.parserForUrl(new URL("http://example.org/test.json?test=abc"), ""));

        assertSame(yamlParser, parser.parserForUrl(new URL("http://example.org/test.yml"), ""));
        assertSame(yamlParser, parser.parserForUrl(new URL("http://example.org/test.yaml"), ""));
        assertSame(yamlParser, parser.parserForUrl(new URL("http://example.org/test.yaml?test=abc"), ""));
        assertSame(yamlParser, parser.parserForUrl(new URL("http://example.org/test"), "application/x-yaml"));

        assertNull(parser.parserForUrl(new URL("http://example.org/test"), ""));
    }

    @Test
    public void parserForUrl_Stdin() {
        MultiFormatJsonNodeParser parser = new MultiFormatJsonNodeParser(createParsersSet());

        // Test stdin:json URL
        URL stdinJsonUrl = new ResourceFactory("stdin:json").getUrl();
        assertSame(jsonParser, parser.parserForUrl(stdinJsonUrl, "application/json"));

        // Test stdin:yaml URL
        URL stdinYamlUrl = new ResourceFactory("stdin:yaml").getUrl();
        assertSame(yamlParser, parser.parserForUrl(stdinYamlUrl, "application/x-yaml"));

        // Test stdin:yml URL
        URL stdinYmlUrl = new ResourceFactory("stdin:yml").getUrl();
        assertSame(yamlParser, parser.parserForUrl(stdinYmlUrl, "application/x-yaml"));
    }
}
