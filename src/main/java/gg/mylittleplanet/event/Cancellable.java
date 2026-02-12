package gg.mylittleplanet.event;

/**
 * Something that can be cancelled.
 */
public interface Cancellable {
    /**
     * Gets the cancelled state.
     *
     * @return the cancelled state
     */
    boolean cancelled();

    /**
     * Sets the cancelled state.
     *
     * @param cancelled the cancelled state
     */
    void cancelled(final boolean cancelled);
}
