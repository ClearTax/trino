/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.deltalake.transactionlog.writer;

import io.trino.filesystem.FileMayHaveAlreadyExistedException;
import io.trino.filesystem.ForwardingTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.plugin.deltalake.DefaultDeltaLakeFileSystemFactory;
import io.trino.plugin.deltalake.NoOpTableCredentialsProvider;
import org.junit.jupiter.api.Test;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Optional;

import static com.google.common.primitives.Bytes.concat;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestOciTransactionLogSynchronizer
{
    private static final Location LOG_ENTRY = Location.of("memory:///table/_delta_log/00000000000000000001.json");
    private static final String OTHER_LOG_ENTRY = "{\"commitInfo\":{\"queryId\":\"other\"}}";

    @Test
    void testUncertainCreateOfOwnEntrySucceeds()
            throws IOException
    {
        TrinoFileSystem fileSystem = new MemoryFileSystem();
        byte[] entry = logEntry();
        fileSystem.newOutputFile(LOG_ENTRY).createExclusive(entry);

        write(new FailingCreateFileSystem(fileSystem, mayHaveAlreadyExisted()), entry);
    }

    @Test
    void testUncertainCreateOfOtherEntryConflicts()
            throws IOException
    {
        TrinoFileSystem fileSystem = new MemoryFileSystem();
        fileSystem.newOutputFile(LOG_ENTRY).createExclusive(OTHER_LOG_ENTRY.getBytes(UTF_8));

        assertThatThrownBy(() -> write(new FailingCreateFileSystem(fileSystem, mayHaveAlreadyExisted()), logEntry()))
                .isInstanceOf(TransactionConflictException.class)
                .cause()
                .isInstanceOf(TransactionConflictException.class)
                .hasMessage("Conflict detected while writing Transaction Log entry %s to OCI".formatted(LOG_ENTRY));
    }

    @Test
    void testUncertainCreateOfLongerEntryConflicts()
            throws IOException
    {
        TrinoFileSystem fileSystem = new MemoryFileSystem();
        fileSystem.newOutputFile(LOG_ENTRY).createExclusive(concat(new byte[] {'\n'}, logEntry()));

        assertThatThrownBy(() -> write(new FailingCreateFileSystem(fileSystem, mayHaveAlreadyExisted()), logEntry()))
                .isInstanceOf(TransactionConflictException.class)
                .cause()
                .isInstanceOf(TransactionConflictException.class)
                .hasMessage("Conflict detected while writing Transaction Log entry %s to OCI".formatted(LOG_ENTRY));
    }

    @Test
    void testUncertainCreateOfUnreadableEntryConflicts()
    {
        assertThatThrownBy(() -> write(new FailingCreateFileSystem(new MemoryFileSystem(), mayHaveAlreadyExisted()), logEntry()))
                .isInstanceOf(TransactionConflictException.class)
                .cause()
                .isInstanceOf(FileNotFoundException.class);
    }

    @Test
    void testExistingEntryConflicts()
            throws IOException
    {
        TrinoFileSystem fileSystem = new MemoryFileSystem();
        fileSystem.newOutputFile(LOG_ENTRY).createExclusive(logEntry());

        assertThatThrownBy(() -> write(fileSystem, logEntry()))
                .isInstanceOf(TransactionConflictException.class)
                .hasMessage("Conflict detected while writing Transaction Log entry %s to OCI".formatted(LOG_ENTRY));
    }

    @Test
    void testFailedCreateOfOwnEntrySucceeds()
            throws IOException
    {
        TrinoFileSystem fileSystem = new MemoryFileSystem();
        byte[] entry = logEntry();
        fileSystem.newOutputFile(LOG_ENTRY).createExclusive(entry);

        write(new FailingCreateFileSystem(fileSystem, new IOException("Put failed")), entry);
    }

    @Test
    void testFailedCreateOfOtherEntryFails()
            throws IOException
    {
        TrinoFileSystem fileSystem = new MemoryFileSystem();
        fileSystem.newOutputFile(LOG_ENTRY).createExclusive(OTHER_LOG_ENTRY.getBytes(UTF_8));
        IOException failure = new IOException("Put failed");

        assertThatThrownBy(() -> write(new FailingCreateFileSystem(fileSystem, failure), logEntry()))
                .isInstanceOf(UncheckedIOException.class)
                .cause()
                .isSameAs(failure);
    }

    @Test
    void testFailedCreateOfMissingEntryFails()
    {
        IOException failure = new IOException("Put failed");

        assertThatThrownBy(() -> write(new FailingCreateFileSystem(new MemoryFileSystem(), failure), logEntry()))
                .isInstanceOf(UncheckedIOException.class)
                .cause()
                .isSameAs(failure);
        assertThat(failure.getSuppressed()).singleElement().isInstanceOf(FileNotFoundException.class);
    }

    private static void write(TrinoFileSystem fileSystem, byte[] entry)
    {
        new OciTransactionLogSynchronizer(new DefaultDeltaLakeFileSystemFactory(_ -> fileSystem, new NoOpTableCredentialsProvider()))
                .write(SESSION, Optional.empty(), "cluster", LOG_ENTRY, entry);
    }

    private static byte[] logEntry()
    {
        return "{\"commitInfo\":{\"queryId\":\"%s\"}}".formatted(SESSION.getQueryId()).getBytes(UTF_8);
    }

    private static IOException mayHaveAlreadyExisted()
    {
        return new FileMayHaveAlreadyExistedException("Provenance of %s could not be verified".formatted(LOG_ENTRY), null);
    }

    private static class FailingCreateFileSystem
            extends ForwardingTrinoFileSystem
    {
        private final IOException failure;

        FailingCreateFileSystem(TrinoFileSystem delegate, IOException failure)
        {
            super(delegate);
            this.failure = requireNonNull(failure, "failure is null");
        }

        @Override
        public TrinoOutputFile newOutputFile(Location location)
        {
            return new FailingCreateOutputFile(super.newOutputFile(location), failure);
        }
    }

    private record FailingCreateOutputFile(TrinoOutputFile delegate, IOException failure)
            implements TrinoOutputFile
    {
        @Override
        public void createExclusive(byte[] data)
                throws IOException
        {
            throw failure;
        }

        @Override
        public void createOrOverwrite(byte[] data)
                throws IOException
        {
            delegate.createOrOverwrite(data);
        }

        @Override
        public TrinoOutputStream create(AggregatedMemoryContext memoryContext)
                throws IOException
        {
            return delegate.create(memoryContext);
        }

        @Override
        public Location location()
        {
            return delegate.location();
        }
    }
}
