package gg.mylittleplanet.event;

/**
 * An abstract implementation of something that can be cancelled.
 */
public abstract class AbstractCancellable implements Cancellable {
    protected boolean cancelled;

    protected AbstractCancellable() {
    }

    @Override
    public boolean cancelled() {
        return this.cancelled;
    }

    @Override
    public void cancelled(final boolean cancelled) {
        this.cancelled = cancelled;
    }
}
