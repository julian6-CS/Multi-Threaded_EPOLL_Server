
#include <stdio.h>
#include <stdlib.h>
#include <assert.h>
#include <stdint.h>
#include <string.h>

#define VECTOR_MIN_CAPACITY 8

typedef struct {
    size_t capacity;
    size_t size;
    void **items;
    size_t head;
} Vector;


/* =========================================
   INTERNAL HELPER FUNCTIONS
   ========================================= */

/*
 * Convert a logical index into a physical
 * index within the circular buffer.
 */
static inline size_t vector_index(
    const Vector *vec,
    size_t index
) {
    return (vec->head + index)
           & (vec->capacity - 1);
}


/*
 * Find the next power of two that can
 * accommodate the requested capacity.
 *
 * Returns 0 if the capacity would overflow.
 */
static size_t vector_round_capacity(
    size_t desired
) {
    size_t capacity = VECTOR_MIN_CAPACITY;

    if (desired > SIZE_MAX / sizeof(void *))
        return 0;

    while (capacity < desired) {
        if (capacity > SIZE_MAX / 2)
            return 0;

        capacity *= 2;
    }

    if (capacity > SIZE_MAX / sizeof(void *))
        return 0;

    return capacity;
}


/* =========================================
   INITIALIZATION AND CAPACITY
   ========================================= */

int vector_init(
    Vector *vec,
    size_t desired_capacity
) {
    if (!vec)
        return 0;

    *vec = (Vector){0};

    size_t capacity =
        vector_round_capacity(desired_capacity);

    if (capacity == 0)
        return 0;

    void **items = calloc(
        capacity,
        sizeof(void *)
    );

    if (!items)
        return 0;

    vec->items = items;
    vec->capacity = capacity;
    vec->size = 0;
    vec->head = 0;

    return 1;
}


size_t vector_size(Vector *vec) {
    return vec ? vec->size : 0;
}


size_t vector_cap(Vector *vec) {
    return vec ? vec->capacity : 0;
}


int vector_empty(const Vector *vec) {
    return !vec || vec->size == 0;
}


/*
 * Expand the vector without losing its
 * existing allocation if allocation fails.
 */
int vector_reserve(
    Vector *vec,
    size_t desired_capacity
) {
    if (!vec || !vec->items)
        return 0;

    if (desired_capacity <= vec->capacity)
        return 1;

    size_t new_capacity =
        vector_round_capacity(desired_capacity);

    if (new_capacity == 0)
        return 0;

    void **new_items = calloc(
        new_capacity,
        sizeof(void *)
    );

    if (!new_items)
        return 0;

    /*
     * Copy the logical contents in order.
     * The resized buffer begins at index 0.
     */
    size_t first = vec->capacity - vec->head;

    if (first > vec->size)
        first = vec->size;

    memcpy(
        new_items,
        vec->items + vec->head,
        first * sizeof(void *)
    );

    memcpy(
        new_items + first,
        vec->items,
        (vec->size - first) * sizeof(void *)
    );

    free(vec->items);

    vec->items = new_items;
    vec->capacity = new_capacity;
    vec->head = 0;

    return 1;
}


/*
 * Ensure space exists for one more item.
 */
static int vector_ensure_space(Vector *vec) {
    if (!vec || !vec->items)
        return 0;

    if (vec->size < vec->capacity)
        return 1;

    if (vec->capacity > SIZE_MAX / 2)
        return 0;

    return vector_reserve(
        vec,
        vec->capacity * 2
    );
}


/* =========================================
   ELEMENT ACCESS
   ========================================= */

void *vector_get(
    Vector *vec,
    size_t index
) {
    if (!vec || index >= vec->size)
        return NULL;

    return vec->items[
        vector_index(vec, index)
    ];
}


void *vector_at(
    Vector *vec,
    size_t index
) {
    assert(vec != NULL);
    assert(index < vec->size);

    return vec->items[
        vector_index(vec, index)
    ];
}


/*
 * Replaces a pointer without freeing
 * the previous pointer.
 *
 * Preserves your original behavior.
 */
int vector_set(
    Vector *vec,
    size_t index,
    void *item
) {
    if (!vec || index >= vec->size)
        return 0;

    vec->items[
        vector_index(vec, index)
    ] = item;

    return 1;
}


/*
 * Replace an element and return the old
 * pointer to the caller.
 */
void *vector_replace(
    Vector *vec,
    size_t index,
    void *item
) {
    if (!vec || index >= vec->size)
        return NULL;

    size_t position = vector_index(vec, index);

    void *old_item = vec->items[position];

    vec->items[position] = item;

    return old_item;
}


/* =========================================
   INSERTION
   ========================================= */

int vector_pushback(
    Vector *vec,
    void *item
) {
    if (!vector_ensure_space(vec))
        return 0;

    size_t position =
        vector_index(vec, vec->size);

    vec->items[position] = item;
    vec->size++;

    return 1;
}


int vector_pushfront(
    Vector *vec,
    void *item
) {
    if (!vector_ensure_space(vec))
        return 0;

    vec->head =
        (vec->head + vec->capacity - 1)
        & (vec->capacity - 1);

    vec->items[vec->head] = item;
    vec->size++;

    return 1;
}


/*
 * Insert at an arbitrary logical index.
 *
 * Shifts whichever side contains fewer
 * elements.
 */
int vector_place(
    Vector *vec,
    void *item,
    size_t index
) {
    if (!vec || !vec->items)
        return 0;

    if (index == 0)
        return vector_pushfront(vec, item);

    if (index >= vec->size)
        return vector_pushback(vec, item);

    if (!vector_ensure_space(vec))
        return 0;

    if (index < vec->size - index) {

        vec->head =
            (vec->head + vec->capacity - 1)
            & (vec->capacity - 1);

        for (size_t i = 0; i < index; i++) {
            vec->items[vector_index(vec, i)] =
                vec->items[vector_index(vec, i + 1)];
        }

    } else {

        for (size_t i = vec->size; i > index; i--) {
            vec->items[vector_index(vec, i)] =
                vec->items[vector_index(vec, i - 1)];
        }
    }

    vec->items[vector_index(vec, index)] = item;
    vec->size++;

    return 1;
}


/* =========================================
   REMOVAL
   ========================================= */

/*
 * Remove and return the last element.
 * Ownership transfers to the caller.
 */
void *pop_back(Vector *vec) {
    if (!vec || vec->size == 0)
        return NULL;

    size_t position =
        vector_index(vec, vec->size - 1);

    void *item = vec->items[position];

    vec->items[position] = NULL;
    vec->size--;

    if (vec->size == 0)
        vec->head = 0;

    return item;
}


/*
 * Remove and return the first element.
 * No shifting or memory copying required.
 */
void *pop_front(Vector *vec) {
    if (!vec || vec->size == 0)
        return NULL;

    void *item = vec->items[vec->head];

    vec->items[vec->head] = NULL;

    vec->head =
        (vec->head + 1)
        & (vec->capacity - 1);

    vec->size--;

    if (vec->size == 0)
        vec->head = 0;

    return item;
}


/*
 * Remove an arbitrary element without
 * freeing the underlying allocation.
 */
void *vector_remove(
    Vector *vec,
    size_t index
) {
    if (!vec || index >= vec->size)
        return NULL;

    if (index == 0)
        return pop_front(vec);

    if (index == vec->size - 1)
        return pop_back(vec);

    void *item =
        vec->items[vector_index(vec, index)];

    if (index < vec->size - index - 1) {

        for (size_t i = index; i > 0; i--) {
            vec->items[vector_index(vec, i)] =
                vec->items[vector_index(vec, i - 1)];
        }

        vec->items[vec->head] = NULL;

        vec->head =
            (vec->head + 1)
            & (vec->capacity - 1);

    } else {

        for (size_t i = index;
             i < vec->size - 1;
             i++) {

            vec->items[vector_index(vec, i)] =
                vec->items[vector_index(vec, i + 1)];
        }

        vec->items[
            vector_index(vec, vec->size - 1)
        ] = NULL;
    }

    vec->size--;

    return item;
}


/*
 * Remove and free an element.
 * Preserves your original behavior.
 */
void vector_delete(
    Vector *vec,
    int index
) {
    if (index < 0)
        return;

    free(vector_remove(vec, (size_t)index));
}


/* =========================================
   CLEANUP AND OWNERSHIP
   ========================================= */

/*
 * Remove all elements using an optional
 * destructor, but retain allocated capacity.
 */
void vector_clear_with(
    Vector *vec,
    void (*destructor)(void *)
) {
    if (!vec || !vec->items)
        return;

    for (size_t i = 0; i < vec->size; i++) {

        size_t position = vector_index(vec, i);

        if (destructor && vec->items[position])
            destructor(vec->items[position]);

        vec->items[position] = NULL;
    }

    vec->size = 0;
    vec->head = 0;
}


/*
 * Destroy the vector with a customizable
 * element destructor.
 *
 * NULL destructor means borrowed pointers.
 */
void vector_destroy_with(
    Vector *vec,
    void (*destructor)(void *)
) {
    if (!vec)
        return;

    vector_clear_with(vec, destructor);

    free(vec->items);

    *vec = (Vector){0};
}


/*
 * Free all elements and the vector storage.
 * Preserves your original behavior.
 */
void vector_destroy(Vector *vec) {
    vector_destroy_with(vec, free);
}


/*
 * Free only the vector storage.
 * Does not free the pointed-to objects.
 */
void vector_destroy_shallow(Vector *vec) {
    vector_destroy_with(vec, NULL);
}
