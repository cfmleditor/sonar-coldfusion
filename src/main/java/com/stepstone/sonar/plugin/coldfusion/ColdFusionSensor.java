/*
Copyright 2016 StepStone GmbH

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package com.stepstone.sonar.plugin.coldfusion;

import com.google.common.base.Preconditions;
import com.stepstone.sonar.plugin.coldfusion.cflint.CFLintAnalyzer;
import com.stepstone.sonar.plugin.coldfusion.cflint.CFLintAnalysisResultImporter;
import com.stepstone.sonar.plugin.coldfusion.cflint.CFlintJSONConfigExporter;

import org.sonar.api.batch.fs.FileSystem;
import org.sonar.api.batch.fs.InputFile;
import org.sonar.api.batch.sensor.Sensor;
import org.sonar.api.batch.sensor.SensorContext;
import org.sonar.api.batch.sensor.SensorDescriptor;
import org.sonar.api.measures.CoreMetrics;
import org.sonar.api.batch.rule.ActiveRules;
import org.sonar.api.utils.log.Logger;
import org.sonar.api.utils.log.Loggers;

import javax.xml.stream.XMLStreamException;
import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class ColdFusionSensor implements Sensor {

    private static final Logger LOGGER = Loggers.get(ColdFusionSensor.class);

    //Compiled once and shared: these are applied to every line of every file
    private static final Pattern CF_TAG_COMPLEXITY =
            Pattern.compile("(<cfif\\s|<cfelseif\\s|<cfcase\\s|<cfloop\\s|<cfoutput\\s*query|iif\\s*\\()");
    private static final Pattern SCRIPT_COMPLEXITY =
            Pattern.compile("(\\b(if|for|while|do|foreach)\\s*\\(|\\scase\\s+[\\w\"\"\\s]+:)");
    private static final Pattern CF_TAG_OPEN =
            Pattern.compile("(<cfif\\s|<cfelseif\\s|<cfcase\\s|<cfloop\\s|<cfoutput\\s*query|\\biif\\s*\\()");
    private static final Pattern CF_TAG_CLOSE =
            Pattern.compile("(</cfif|</cfcase|</cfloop|iif\\s*\\()");

    private final FileSystem fs;
    private final ActiveRules ruleProfile;

    public ColdFusionSensor(FileSystem fs, ActiveRules ruleProfile) {
        Preconditions.checkNotNull(fs);
        Preconditions.checkNotNull(ruleProfile);

        this.fs = fs;
        this.ruleProfile = ruleProfile;
    }


    @Override
    public void describe(SensorDescriptor descriptor) {
        descriptor.onlyOnLanguage(ColdFusionPlugin.LANGUAGE_KEY);
        descriptor.createIssuesForRuleRepository(ColdFusionPlugin.REPOSITORY_KEY);
    }

    @Override
    public void execute(SensorContext context) {
        try {
            analyze(context);
            importResults(context);
            measureProcessor(context);
        } catch (IOException | XMLStreamException e) {
            LOGGER.error("",e);
        }
    }

    private void analyze(SensorContext context) throws IOException, XMLStreamException {
        File configFile = generateCflintConfig();
        try {
            new CFLintAnalyzer(context).analyze(configFile);
        } finally {
            //when analysis is done we delete the created file
            deleteFile(configFile);
        }
    }

    private File generateCflintConfig() throws IOException, XMLStreamException {
        final File configFile = new File(fs.workDir(), "cflint-config.json");
        Collection<String> ruleKeys = ruleProfile.findByRepository(ColdFusionPlugin.REPOSITORY_KEY)
            .stream().map(rule -> rule.ruleKey().toString()).collect(Collectors.toList());
        new CFlintJSONConfigExporter(ruleKeys).save(configFile);
        return configFile;
    }

    private void deleteFile(File configFile) throws IOException {
        if(configFile!= null){
            try {
                Files.deleteIfExists(configFile.toPath());
            } catch ( IOException e ) {
                LOGGER.warn(e.getMessage());
            }
        }
    }

    private void importResults(SensorContext sensorContext) throws IOException {
        try {
            new CFLintAnalysisResultImporter(fs, sensorContext).parse(new File(fs.workDir(), "cflint-result.xml"));
        } catch (XMLStreamException e) {
            LOGGER.error(",e");
        } finally {
            deleteFile(new File(fs.workDir(), "cflint-result.xml"));
        }
    }

    private void measureProcessor(SensorContext context) {
        LOGGER.info("Starting measure processor");

        final List<InputFile> inputFiles = new ArrayList<>();
        for (InputFile inputFile : fs.inputFiles(fs.predicates().hasLanguage(ColdFusionPlugin.LANGUAGE_KEY))) {
            inputFiles.add(inputFile);
        }

        if (inputFiles.isEmpty()) {
            LOGGER.info("Measure processor done");
            return;
        }

        final List<Callable<FileMetrics>> callableTasks = new ArrayList<>(inputFiles.size());
        for (InputFile inputFile : inputFiles) {
            callableTasks.add(() -> countMetrics(inputFile));
        }

        final int threads = Math.min(inputFiles.size(), Runtime.getRuntime().availableProcessors());
        final ExecutorService executorService = Executors.newFixedThreadPool(threads);

        try {
            //Counting is IO and CPU bound and touches nothing shared, so it runs in parallel.
            //Saving measures is not known to be thread safe, so it stays on the sensor thread.
            for (Future<FileMetrics> future : executorService.invokeAll(callableTasks)) {
                try {
                    saveMetrics(future.get(), context);
                } catch (ExecutionException e) {
                    LOGGER.error("Could not compute metrics", e.getCause());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.error("",e);
        } finally {
            executorService.shutdown();
        }

        LOGGER.info("Measure processor done");
    }

    private void saveMetrics(FileMetrics metrics, SensorContext context) {
        context.<Integer>newMeasure().forMetric(CoreMetrics.COMMENT_LINES).on(metrics.inputFile).withValue(metrics.commentLines).save();
        context.<Integer>newMeasure().forMetric(CoreMetrics.NCLOC).on(metrics.inputFile).withValue(metrics.linesOfCode).save();
        context.<Integer>newMeasure().forMetric(CoreMetrics.LINES).on(metrics.inputFile).withValue(metrics.lines).save();
        context.<Integer>newMeasure().forMetric(CoreMetrics.COMPLEXITY).on(metrics.inputFile).withValue(metrics.complexity).save();
    }

    //Very basic and naive line of code counter for Coldfusion
    //Might count a line of code as comment
    private FileMetrics countMetrics(InputFile inputFile) throws IOException {
        String currentLine;
        int commentLines = 0;
        int blankLines = 0;
        int lines = 0;
        int complexity = 1;

        //InputFile.charset() is not populated by every InputFile implementation, so fall
        //back to the filesystem encoding rather than the platform default.
        final Charset charset = inputFile.charset() != null ? inputFile.charset() : fs.encoding();

        try (BufferedReader reader = new BufferedReader(new InputStreamReader(inputFile.inputStream(), charset))) {
            while ((currentLine = reader.readLine()) != null) {
                lines++;

                if (currentLine.contains("<!--")) {
                    commentLines++;
                    if (currentLine.contains("-->")) {
                        continue;
                    }
                    commentLines++;
                    lines++;
                    while (!(reader.readLine()).contains("-->")) {
                        lines++;
                        commentLines++;
                    }
                } else if (currentLine.trim().isEmpty()) {
                    blankLines++;
                    continue;
                }

                complexity = getLineComplexity(currentLine, complexity);
            }
        }
        int linesOfCode = lines-blankLines-commentLines;
        // every 100 lines of code add 1 to the content's complexity
        complexity = complexity + (linesOfCode / 100);

        return new FileMetrics(inputFile, commentLines, linesOfCode, lines, complexity);
    }

    private int getLineComplexity(String currentLine, int complexity) {
        int mcCabeComplexity =0;
        int lineByLineComplexity = 0;
        int lineByLineComplexityIncrement = 4;
        int thisLineComplexityAdd = 0;
        int thisLineComplexitySubtract = 0;

        // SCORE INCREMENTS
        mcCabeComplexity += countRegexOccurrences(currentLine, CF_TAG_COMPLEXITY);
        mcCabeComplexity += countRegexOccurrences(currentLine, SCRIPT_COMPLEXITY);

        thisLineComplexityAdd = countRegexOccurrences(currentLine, CF_TAG_OPEN) * lineByLineComplexityIncrement;
        // TODO: account for script {braces} as well as non-braced if(?)do;else do;
        // The current implementation just counts any opening and closing braces. That's Cheating (and gives inaccurate readings).
        thisLineComplexityAdd += countChar(currentLine, '{') * lineByLineComplexityIncrement;

        lineByLineComplexity += thisLineComplexityAdd;

        // SCORE DECREMENTS
        // Assume iif closes itself on the same line it opens
        thisLineComplexitySubtract = (CF_TAG_CLOSE.split(currentLine).length  - 1) * lineByLineComplexityIncrement;
        thisLineComplexitySubtract += countChar(currentLine,'}') * lineByLineComplexityIncrement;
        lineByLineComplexity -=  thisLineComplexitySubtract;

        complexity += mcCabeComplexity + lineByLineComplexity;
        return complexity;
    }

    private int countRegexOccurrences(String str, Pattern pattern) {
        Matcher matcher = pattern.matcher(str);
        int matches = 0;
        while (matcher.find()) {
            matches = matches + 1;
        }
        return matches;
    }

    private int countChar(String str, char character) {
        int matches = 0;
        for (int i = 0; i < str.length(); i++) {
            if (str.charAt(i) == character) {
                matches++;
            }
        }
        return matches;
    }

    private static final class FileMetrics {

        private final InputFile inputFile;
        private final int commentLines;
        private final int linesOfCode;
        private final int lines;
        private final int complexity;

        private FileMetrics(InputFile inputFile, int commentLines, int linesOfCode, int lines, int complexity) {
            this.inputFile = inputFile;
            this.commentLines = commentLines;
            this.linesOfCode = linesOfCode;
            this.lines = lines;
            this.complexity = complexity;
        }
    }
}
